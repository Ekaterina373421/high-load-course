package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import jakarta.annotation.PreDestroy
import org.postgresql.PGConnection
import org.slf4j.LoggerFactory
import org.springframework.jdbc.core.ConnectionCallback
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component
import ru.quipy.core.EventSourcingProperties
import ru.quipy.domain.Event
import ru.quipy.payments.api.*
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import kotlin.concurrent.thread

/**
 * Кейс 9: вместо синхронного Tiny ES. Те же create/update, но строки event_record
 * пишутся из фона пачками (COPY), платежи не ждут БД.
 */
@Component
class PaymentJournal(
    private val jdbcTemplate: JdbcTemplate,
    objectMapper: ObjectMapper,
    properties: EventSourcingProperties,
) {
    private val logger = LoggerFactory.getLogger(PaymentJournal::class.java)
    private val mapper = objectMapper.copy().registerKotlinModule().registerModules(JavaTimeModule())
    private val copySql = "COPY ${properties.dbSchema}.event_record " +
        "(id, aggregate_table_name, aggregate_id, aggregate_version, event_title, payload, saga_context) FROM STDIN"
    private val states = ConcurrentHashMap<UUID, PaymentAggregateState>()

    // 4 очереди по paymentId: порядок событий одного платежа сохраняется
    private val queues = List(4) { LinkedBlockingQueue<String>(160_000) }

    /** Строки, ещё не записанные в БД. */
    val backlog get() = queues.sumOf { it.size }

    init {
        queues.forEach { queue ->
            thread(isDaemon = true, name = "payment-journal") {
                while (true) {
                    val rows = mutableListOf(queue.take())
                    queue.drainTo(rows, 511)
                    flush(rows)
                }
            }
        }
    }

    fun create(command: (PaymentAggregateState) -> PaymentCreatedEvent): PaymentCreatedEvent {
        val state = PaymentAggregateState()
        val event = command(state)
        state.paymentCreatedApply(event)
        states[event.paymentId] = state
        save(event.paymentId, 1, event)
        return event
    }

    fun <E : Event<PaymentAggregate>> update(paymentId: UUID, command: (PaymentAggregateState) -> E): E {
        val state = states.getValue(paymentId)
        val event = command(state)
        if (event is PaymentSubmittedEvent) {
            state.paymentSubmittedApply(event)
            save(paymentId, 2, event)
        } else {
            states.remove(paymentId) // PROCESSED - последнее событие платежа
            save(paymentId, 3, event)
        }
        return event
    }

    private fun save(paymentId: UUID, version: Long, event: Event<PaymentAggregate>) {
        event.version = version
        val payload = mapper.writeValueAsString(event).replace("\\", "\\\\") // экранирование для COPY
        val row = "$paymentId-$version\taggregate-payment\t$paymentId\t$version\t${event.name}\t$payload\tnull\n"
        if (!queues[Math.floorMod(paymentId.hashCode(), queues.size)].offer(row)) {
            logger.error("Journal queue is full, event lost: payment={}, event={}", paymentId, event.name)
        }
    }

    private fun flush(rows: List<String>) {
        repeat(3) {
            if (copy(rows)) return
            Thread.sleep(50)
        }
        rows.forEach { copy(listOf(it)) } // дубликат id не должен утянуть за собой всю пачку
    }

    private fun copy(rows: List<String>) = try {
        jdbcTemplate.execute(ConnectionCallback {
            it.unwrap(PGConnection::class.java).copyAPI.copyIn(copySql, rows.joinToString("").reader())
        })
        true
    } catch (e: Exception) {
        logger.error("Journal COPY failed, rows={}", rows.size, e)
        false
    }

    @PreDestroy
    fun drain() = repeat(100) { if (backlog > 0) Thread.sleep(50) }
}
