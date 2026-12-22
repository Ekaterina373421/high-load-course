package ru.quipy

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.Executors


@SpringBootApplication
class OnlineShopApplication {
    val log: Logger = LoggerFactory.getLogger(OnlineShopApplication::class.java)

    companion object {
        val appExecutor = Executors.newFixedThreadPool(64, NamedThreadFactory("main-app-executor"))
    }
}

fun main(args: Array<String>) {
    // на 1-2 ядрах JDK HttpClient создаёт по потоку на каждый ответ и захлёбывается под нагрузкой
    if (Runtime.getRuntime().availableProcessors() < 3)
        System.setProperty("java.util.concurrent.ForkJoinPool.common.parallelism", "4")
    runApplication<OnlineShopApplication>(*args)
}
