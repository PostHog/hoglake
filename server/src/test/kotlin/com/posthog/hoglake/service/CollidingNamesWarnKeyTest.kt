package com.posthog.hoglake.service

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.posthog.hoglake.model.HoglakeException
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory

/**
 * The once-per-parent WARN of [CollidingNames] keys on the parent's KIND as
 * well as its id. A column's parent is a table on an alter and a namespace
 * while a table is being created, and the two id spaces overlap: without
 * the kind, table 5 and namespace 5 share one slot and one WARN hides the
 * other.
 */
class CollidingNamesWarnKeyTest {
    private fun warnings(block: () -> Unit): List<String> {
        val capture = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger(CollidingNames::class.java) as Logger
        logger.addAppender(capture)
        try {
            block()
        } finally {
            logger.detachAppender(capture)
        }
        return capture.list.filter { it.level == Level.WARN }.map { it.formattedMessage }
    }

    @Test
    fun `a table and a namespace with the same id are two parents`() {
        // A catalog name of its own: the dedupe set is process-wide.
        val catalog = "warn-key-${System.nanoTime()}"
        val accept = CollidingNames(refuse = false)
        val logged =
            warnings {
                accept.at(catalog, 5, CollidingNames.Parent.TABLE).found(CollidingNames.Kind.COLUMN) {
                    HoglakeException.Validation("on the table")
                }
                accept.at(catalog, 5).found(CollidingNames.Kind.COLUMN) {
                    HoglakeException.Validation("on the namespace")
                }
                // The same parent again: deduped.
                accept.at(catalog, 5).found(CollidingNames.Kind.COLUMN) {
                    HoglakeException.Validation("on the namespace, again")
                }
            }
        assertThat(logged.filter { catalog in it }).hasSize(2)
            .anySatisfy { assertThat(it).contains("on the table") }
            .anySatisfy { assertThat(it).contains("on the namespace") }
    }
}
