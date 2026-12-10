package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.common.utils.SlidingWindowRateLimiter
import java.io.IOException
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletionException
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val paymentFlowMetrics: PaymentFlowMetrics,
    private val paymentAttemptMetrics: PaymentAttemptMetrics,
    private val processingReserveMillis: Long,
    private val attemptTimeoutMillis: Long = 0L,
    private val maxAttempts: Int = 2,
    private val retryTimeouts: Boolean = false,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        val mapper = ObjectMapper().registerKotlinModule()

        private val completionThreadNumber = AtomicInteger()
        private val completionExecutor = Executors.newFixedThreadPool(64) { task ->
            Thread(task, "payment-completion-${completionThreadNumber.incrementAndGet()}").apply {
                isDaemon = true
            }
        }

        private val client = HttpClient.newBuilder().build()
    }

    private class AsyncPaymentState(
        val paymentId: UUID,
        val amount: Int,
        val paymentStartedAt: Long,
        val deadlineAt: Long,
        val transactionId: UUID,
    ) {
        var attempts: Int = 0
        var finalBody: ExternalSysResponse? = null
        var slotAcquired: Boolean = false
        val finished = AtomicBoolean(false)
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    // кейс 1. создаем rate limiter с лимитом из настроек аккаунта
    private val rateLimiter = SlidingWindowRateLimiter(
        rateLimitPerSec.toLong(),
        Duration.ofMillis(SlidingWindowRateLimiter.WINDOW_MILLIS.toLong()),
    )

    // кейс 2. создаем окно in-flight запросов с лимитом из настроек аккаунта
    private val inFlightSemaphore = Semaphore(parallelRequests, true)

    init {
        require(attemptTimeoutMillis >= 0)
        require(maxAttempts > 0)
        paymentAttemptMetrics.registerAccount(accountName)
        logger.info("[$accountName] Attempt policy: timeoutMillis=$attemptTimeoutMillis, maxAttempts=$maxAttempts, retryTimeouts=$retryTimeouts")
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val transactionId = UUID.randomUUID()
        val state = AsyncPaymentState(paymentId, amount, paymentStartedAt, deadline, transactionId)

        try {
            if (!canBeProcessedBefore(state.deadlineAt)) {
                rejectBeforeSubmission(paymentId, paymentStartedAt, deadline, state.deadlineAt)
                return
            }

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            // Фиксируем регистрацию отправки в Event Store ровно один раз (до retry-цикла).
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }

            logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

            if (!acquireInitialSlot(state)) {
                finishPayment(state, null)
                return
            }

            dispatchAttempt(state)
        } catch (e: Exception) {
            handleUnexpectedFailure(state, e)
        }
    }

    private fun acquireInitialSlot(state: AsyncPaymentState): Boolean {
        val pureHttpTimeMs = requestAverageProcessingTime.toMillis().coerceAtLeast(0)
        val minimumAttemptBudget = if (attemptTimeoutMillis > 0)
            attemptTimeoutMillis else pureHttpTimeMs
        val requiredReserve = if (attemptTimeoutMillis > 0)
            minimumAttemptBudget else processingReserveMillis
        val slotTimeoutMillis = state.deadlineAt - now() - requiredReserve

        if (slotTimeoutMillis <= 0) return false

        val acquired = try {
            inFlightSemaphore.tryAcquire(slotTimeoutMillis, TimeUnit.MILLISECONDS)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }

        state.slotAcquired = acquired
        return acquired
    }

    private fun dispatchAttempt(state: AsyncPaymentState) {
        val pureHttpTimeMs = requestAverageProcessingTime.toMillis().coerceAtLeast(0)
        val minimumAttemptBudget = if (attemptTimeoutMillis > 0)
            attemptTimeoutMillis else pureHttpTimeMs
        val requiredReserve = if (attemptTimeoutMillis > 0) minimumAttemptBudget
            else if (state.attempts == 0) processingReserveMillis else pureHttpTimeMs
        val slotTimeoutMillis = state.deadlineAt - now() - requiredReserve
        if (slotTimeoutMillis <= 0) {
            finishPayment(state, state.finalBody)
            return
        }

        val limiterStartedAt = System.nanoTime()
        val permitted = rateLimiter.awaitPermission(state.deadlineAt - minimumAttemptBudget)
        val limiterWaitNanos = System.nanoTime() - limiterStartedAt
        val dispatchWaitMillis = (now() - state.paymentStartedAt).coerceAtLeast(0)

        if (!permitted) {
            logger.warn(
                "[$accountName] Dispatch permission rejected: payment=${state.paymentId}, txId=${state.transactionId}, " +
                    "dispatchWaitMillis=$dispatchWaitMillis, " +
                    "limiterWaitMillis=${TimeUnit.NANOSECONDS.toMillis(limiterWaitNanos)}, " +
                    "remainingMillis=${state.deadlineAt - now()}, processingReserveMillis=$processingReserveMillis, " +
                    "attempt=${state.attempts}"
            )
            finishPayment(state, state.finalBody)
            return
        }

        val remainingForHttp = state.deadlineAt - now()
        if (remainingForHttp <= 0 || (attemptTimeoutMillis > 0 && remainingForHttp < attemptTimeoutMillis)) {
            finishPayment(state, state.finalBody)
            return
        }

        val httpTimeoutMillis = if (attemptTimeoutMillis > 0)
            minOf(attemptTimeoutMillis, remainingForHttp) else remainingForHttp

        val nextAttempt = state.attempts + 1
        val request = HttpRequest.newBuilder()
            .uri(
                URI(
                    "http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=${state.transactionId}&paymentId=${state.paymentId}&amount=${state.amount}"
                )
            )
            .timeout(Duration.ofMillis(httpTimeoutMillis))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        state.attempts = nextAttempt
        logger.info(
            "[$accountName] Dispatch: payment=${state.paymentId}, txId=${state.transactionId}, " +
                "dispatchWaitMillis=$dispatchWaitMillis, " +
                "limiterWaitMillis=${TimeUnit.NANOSECONDS.toMillis(limiterWaitNanos)}, " +
                "remainingMillis=${state.deadlineAt - now()}, attempt=${state.attempts}"
        )
        paymentFlowMetrics.sent()

        if (state.attempts > 1) paymentAttemptMetrics.retryStarted(accountName)

        val httpStartedAt = System.nanoTime()
        try {
            client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .whenCompleteAsync({ response, error ->
                    try {
                        handleHttpCompletion(state, response, error, httpStartedAt)
                    } catch (e: Exception) {
                        handleUnexpectedFailure(state, e)
                    }
                }, completionExecutor)
        } catch (e: Exception) {
            handleHttpFailure(state, e, httpStartedAt)
        }
    }

    private fun handleHttpCompletion(
        state: AsyncPaymentState,
        response: HttpResponse<String>?,
        error: Throwable?,
        httpStartedAt: Long,
    ) {
        var httpOutcome = "error"
        val body = if (error != null) {
            val cause = unwrapCompletionException(error)
            httpOutcome = classifyHttpError(cause)
            logger.error(
                "[$accountName] [ERROR] Payment HTTP call failed for txId: ${state.transactionId}, " +
                    "payment: ${state.paymentId}, attempt=${state.attempts}",
                cause,
            )
            ExternalSysResponse(
                state.transactionId.toString(),
                state.paymentId.toString(),
                false,
                cause.message,
            )
        } else {
            val responseBody = response?.body()
            try {
                mapper.readValue(responseBody, ExternalSysResponse::class.java).also {
                    httpOutcome = if (
                        response != null &&
                        response.statusCode() in 200..299 &&
                        it.result
                    ) "success" else "provider_failure"
                }
            } catch (e: Exception) {
                httpOutcome = "invalid_response"
                logger.error(
                    "[$accountName] [ERROR] Payment processed for txId: ${state.transactionId}, " +
                        "payment: ${state.paymentId}, result code: ${response?.statusCode()}, reason: $responseBody",
                    e,
                )
                ExternalSysResponse(
                    state.transactionId.toString(),
                    state.paymentId.toString(),
                    false,
                    e.message,
                )
            }
        }

        val httpDurationNanos = System.nanoTime() - httpStartedAt
        paymentAttemptMetrics.recordHttp(accountName, httpOutcome, httpDurationNanos)
        paymentFlowMetrics.completed()
        logger.info(
            "[$accountName] HTTP completed: payment=${state.paymentId}, txId=${state.transactionId}, " +
                "httpDurationMillis=${TimeUnit.NANOSECONDS.toMillis(httpDurationNanos)}, " +
                "remainingMillis=${state.deadlineAt - now()}"
        )

        state.finalBody = body
        logger.warn(
            "[$accountName] Payment processed for txId: ${state.transactionId}, payment: ${state.paymentId}, " +
                "succeeded: ${body.result}, message: ${body.message}, attempt=${state.attempts}"
        )

        val isTemporaryError =
            !body.result && body.message?.trim()?.equals("Temporary error", ignoreCase = true) == true
        val retryableTimeout = retryTimeouts && httpOutcome == "timeout"
        if (body.result || !(isTemporaryError || retryableTimeout)) {
            finishPayment(state, body)
            return
        }

        if (state.attempts < maxAttempts) {
            logger.info(
                "[$accountName] Retry candidate: payment=${state.paymentId}, txId=${state.transactionId}, " +
                    "attempt=${state.attempts}, reason=$httpOutcome, remainingMillis=${state.deadlineAt - now()}"
            )
            dispatchAttempt(state)
        } else {
            finishPayment(state, body)
        }
    }

    private fun handleHttpFailure(state: AsyncPaymentState, error: Exception, httpStartedAt: Long) {
        val cause = unwrapCompletionException(error)
        val httpOutcome = classifyHttpError(cause)
        val httpDurationNanos = System.nanoTime() - httpStartedAt


        logger.error(
            "[$accountName] [ERROR] Payment HTTP call failed for txId: ${state.transactionId}, " +
                "payment: ${state.paymentId}, attempt=${state.attempts}",
            cause,
        )

        paymentAttemptMetrics.recordHttp(accountName, httpOutcome, httpDurationNanos)
        paymentFlowMetrics.completed()
        logger.info(
            "[$accountName] HTTP completed: payment=${state.paymentId}, txId=${state.transactionId}, " +
                "httpDurationMillis=${TimeUnit.NANOSECONDS.toMillis(httpDurationNanos)}, " +
                "remainingMillis=${state.deadlineAt - now()}"
        )


        val body = ExternalSysResponse(
            state.transactionId.toString(),
            state.paymentId.toString(),
            false,
            cause.message,
        )
        state.finalBody = body

        val retryableTimeout = retryTimeouts && httpOutcome == "timeout"
        if (retryableTimeout && state.attempts < maxAttempts) {
            logger.info(
                "[$accountName] Retry candidate: payment=${state.paymentId}, txId=${state.transactionId}, " +
                    "attempt=${state.attempts}, reason=$httpOutcome, remainingMillis=${state.deadlineAt - now()}"
            )
            dispatchAttempt(state)
        } else {
            finishPayment(state, body)
        }
    }

    private fun finishPayment(state: AsyncPaymentState, result: ExternalSysResponse?) {
        if (!state.finished.compareAndSet(false, true)) return


        try {
            if (result != null) {
                // HTTP-запрос вызвался хотя бы раз: пишем реальный результат провайдера (true или false)
                paymentESService.update(state.paymentId) {
                    it.logProcessing(
                        result.result,
                        now(),
                        state.transactionId,
                        reason = result.message ?: if (result.result) "SUCCESS" else "Failed after ${state.attempts} attempt(s)",
                    )
                }
            } else {
                // До HTTP вызова дело не дошло (превышен бюджет времени/семафора/rate limiter)
                paymentFlowMetrics.rejectedDeadline()
                logger.warn(
                    "[$accountName] Payment ${state.paymentId} rejected locally: deadline exceeded " +
                        "(deadline=${state.deadlineAt}, now=${now()}, " +
                        "dispatchWaitMillis=${(now() - state.paymentStartedAt).coerceAtLeast(0)}, " +
                        "remainingMillis=${state.deadlineAt - now()}, processingReserveMillis=$processingReserveMillis)"
                )
                paymentESService.update(state.paymentId) {
                    it.logProcessing(
                        false,
                        now(),
                        state.transactionId,
                        reason = "Deadline exceeded before HTTP execution.",
                    )
                }
            }
        } catch (e: Exception) {
            logger.error(
                "[$accountName] Payment failed for txId: ${state.transactionId}, payment: ${state.paymentId}",
                e,
            )
            try {
                paymentESService.update(state.paymentId) {
                    it.logProcessing(false, now(), state.transactionId, reason = e.message)
                }
            } catch (updateError: Exception) {
                logger.error(
                    "[$accountName] Не удалось записать итог оплаты ${state.paymentId} в Event Store",
                    updateError,
                )
            }
        } finally {
            if (state.slotAcquired) {
                inFlightSemaphore.release()
                state.slotAcquired = false
            }
        }
    }

    private fun handleUnexpectedFailure(state: AsyncPaymentState, e: Exception) {
        if (!state.finished.compareAndSet(false, true)) return

        try {
            when (e) {
                is SocketTimeoutException, is HttpTimeoutException -> {
                    logger.error("[$accountName] Payment timeout for txId: ${state.transactionId}, payment: ${state.paymentId}", e)
                    paymentESService.update(state.paymentId) {
                        it.logProcessing(false, now(), state.transactionId, reason = "Request timeout.")
                    }
                }
                else -> {
                    logger.error("[$accountName] Payment failed for txId: ${state.transactionId}, payment: ${state.paymentId}", e)
                    paymentESService.update(state.paymentId) {
                        it.logProcessing(false, now(), state.transactionId, reason = e.message)
                    }
                }
            }
        } catch (updateError: Exception) {
            logger.error(
                "[$accountName] Не удалось записать итог оплаты ${state.paymentId} в Event Store",
                updateError,
            )
        } finally {
            if (state.slotAcquired) {
                inFlightSemaphore.release()
                state.slotAcquired = false
            }
        }
    }

    private fun classifyHttpError(error: Throwable): String = when {
        error is HttpTimeoutException -> "timeout"
        error is SocketTimeoutException -> "timeout"
        error is InterruptedIOException && error.message?.contains("timeout", ignoreCase = true) == true -> "timeout"
        error is IOException -> "io_error"
        else -> "error"
    }

    private fun unwrapCompletionException(error: Throwable): Throwable {
        var cause = error
        while (cause is CompletionException && cause.cause != null) {
            cause = cause.cause!!
        }
        return cause
    }

    private fun canBeProcessedBefore(deadlineAt: Long) = now() + processingReserveMillis < deadlineAt

    // Оплату, которая не успеет до дедлайна, обрабатываем локально: провайдера не беспокоим, но исход фиксируем
    // в event store, чтобы сервис тестирования увидел завершённый жизненный цикл оплаты
    private fun rejectBeforeSubmission(paymentId: UUID, paymentStartedAt: Long, deadline: Long, deadlineAt: Long) {
        paymentFlowMetrics.rejectedDeadline()
        val transactionId = UUID.randomUUID()
        logger.warn(
            "[$accountName] Payment $paymentId rejected locally: deadline exceeded " +
                    "(deadline=$deadline, deadlineAt=$deadlineAt, now=${now()}, " +
                    "dispatchWaitMillis=${(now() - paymentStartedAt).coerceAtLeast(0)}, " +
                    "remainingMillis=${deadlineAt - now()}, processingReserveMillis=$processingReserveMillis)"
        )
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }
        paymentESService.update(paymentId) {
            it.logProcessing(false, now(), transactionId, reason = "Deadline exceeded before submission.")
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    override fun accountProperties() = properties

    override fun processingReserveMillis() = processingReserveMillis

    // Кейс 5: входная проверка не используется для
    // допуска - её заменил ingress rate limiter в OrderPayer
    override fun canAcceptPayment(): Boolean = isEnabled()

}

public fun now() = System.currentTimeMillis()