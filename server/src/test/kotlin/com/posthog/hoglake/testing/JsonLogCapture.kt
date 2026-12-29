package com.posthog.hoglake.testing

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import net.logstash.logback.encoder.LogstashEncoder
import org.slf4j.LoggerFactory
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The lines one structured logger writes, encoded by the real
 * LogstashEncoder with logback.xml's settings (no MDC), so an assertion is on
 * the JSON stdout carries. Encoded at append time, while the MDC is live.
 */
class JsonLogCapture(loggerName: String) : AutoCloseable {
    private val logger = LoggerFactory.getLogger(loggerName) as Logger
    private val raw = CopyOnWriteArrayList<String>()
    private val json = ObjectMapper()

    private val appender =
        object : AppenderBase<ILoggingEvent>() {
            private val encoder =
                LogstashEncoder().apply {
                    context = LoggerFactory.getILoggerFactory() as LoggerContext
                    setIncludeMdc(false)
                    start()
                }

            override fun append(event: ILoggingEvent) {
                raw += String(encoder.encode(event))
            }
        }.apply {
            context = LoggerFactory.getILoggerFactory() as LoggerContext
            start()
            logger.addAppender(this)
        }

    /** The lines as written, for "this never appears" assertions. */
    fun raw(): List<String> = raw.toList()

    fun lines(): List<JsonNode> = raw.map(json::readTree)

    fun clear() = raw.clear()

    override fun close() {
        logger.detachAppender(appender)
        appender.stop()
    }
}
