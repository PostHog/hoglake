package com.posthog.hoglake.service

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse
import software.amazon.awssdk.services.s3.model.HeadObjectRequest
import software.amazon.awssdk.services.s3.model.HeadObjectResponse
import software.amazon.awssdk.services.s3.model.S3Exception
import java.lang.reflect.Proxy

class RemovalStoreTest {
    private fun fakeS3(
        onHead: (HeadObjectRequest) -> HeadObjectResponse,
        onDelete: (DeleteObjectRequest) -> DeleteObjectResponse,
    ): S3Client =
        Proxy.newProxyInstance(S3Client::class.java.classLoader, arrayOf(S3Client::class.java)) { _, method, args ->
            when (method.name) {
                "headObject" -> onHead(args[0] as HeadObjectRequest)
                "deleteObject" -> onDelete(args[0] as DeleteObjectRequest)
                "close" -> Unit
                else -> throw UnsupportedOperationException(method.name)
            }
        } as S3Client

    private fun s3Error(status: Int): S3Exception =
        S3Exception.builder().statusCode(status).message("status $status").build() as S3Exception

    @Test
    fun `deleteIfExists drains absent object when HeadObject returns 403 without ListBucket`() {
        var deletedKey: String? = null
        val store =
            RemovalStore(
                fakeS3(
                    onHead = { throw s3Error(403) },
                    onDelete = { req ->
                        deletedKey = req.key()
                        DeleteObjectResponse.builder().build()
                    },
                ),
            )

        assertEquals(RemovalStore.Outcome.MISSING, store.deleteIfExists("s3://bucket/data/missing.parquet"))
        assertEquals("data/missing.parquet", deletedKey)
    }

    @Test
    fun `deleteIfExists fails closed when both HeadObject and DeleteObject return 403`() {
        val store =
            RemovalStore(
                fakeS3(
                    onHead = { throw s3Error(403) },
                    onDelete = { throw s3Error(403) },
                ),
            )

        val err =
            assertThrows(S3Exception::class.java) {
                store.deleteIfExists("s3://bucket/other/forbidden.parquet")
            }
        assertEquals(403, err.statusCode())
    }

    @Test
    fun `deleteIfExists skips DeleteObject when HeadObject returns 404`() {
        var deleteCalls = 0
        val store =
            RemovalStore(
                fakeS3(
                    onHead = { throw s3Error(404) },
                    onDelete = {
                        deleteCalls++
                        DeleteObjectResponse.builder().build()
                    },
                ),
            )

        assertEquals(RemovalStore.Outcome.MISSING, store.deleteIfExists("s3://bucket/data/absent.parquet"))
        assertEquals(0, deleteCalls)
    }
}
