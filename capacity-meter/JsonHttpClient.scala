package capacitymeter

import java.nio.file.Files
import java.security.KeyStore
import java.util.concurrent.TimeUnit
import javax.net.ssl.{KeyManagerFactory, SSLContext, TrustManagerFactory}

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.{ConnectionContext, Http}
import org.apache.pekko.http.scaladsl.model._
import org.apache.pekko.util.ByteString

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.control.NonFatal

/**
 * Narrow POST JSON port used by [[HttpUsageApiClient]].
 *
 * Uses Pekko HTTP.
 * Production should prefer a shared HTTP client with retries and TLS helpers;
 * this sketch builds an SSLContext from PKCS12 directly.
 */
trait JsonHttpClient {
  def postJson(url: String, body: String): Future[HttpStatus]
}

final case class HttpStatus(code: Int, body: String)

/**
 * Pekko HTTP + mTLS — versions match cloud `pekkoVersion` / `pekkoHttpVersion`.
 */
final class PekkoMtlsJsonHttpClient(tls: TlsConfig, timeout: FiniteDuration)(
  implicit system: ActorSystem
) extends JsonHttpClient {
  implicit private val ec: ExecutionContext = system.dispatcher

  private val httpsContext = ConnectionContext.httpsClient(buildSslContext(tls))

  def postJson(url: String, body: String): Future[HttpStatus] = {
    val request = HttpRequest(
      method = HttpMethods.POST,
      uri = Uri(url),
      entity = HttpEntity(ContentTypes.`application/json`, ByteString(body))
    )
    Http()
      .singleRequest(request, connectionContext = httpsContext)
      .flatMap { response =>
        response.entity
          .toStrict(timeout)
          .map { strict =>
            HttpStatus(response.status.intValue(), strict.data.utf8String)
          }
      }
  }

  private def buildSslContext(tlsCfg: TlsConfig): SSLContext = {
    val keyStore = loadStore(tlsCfg.keystorePath, tlsCfg.keystorePassword, tlsCfg.keystoreType)
    val trustStore = loadStore(tlsCfg.truststorePath, tlsCfg.truststorePassword, tlsCfg.truststoreType)
    val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    kmf.init(keyStore, tlsCfg.keystorePassword.toCharArray)
    val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    tmf.init(trustStore)
    val ctx = SSLContext.getInstance("TLS")
    ctx.init(kmf.getKeyManagers, tmf.getTrustManagers, null)
    ctx
  }

  private def loadStore(path: java.nio.file.Path, password: String, storeType: String): KeyStore = {
    val ks = KeyStore.getInstance(storeType)
    val in = Files.newInputStream(path)
    try ks.load(in, password.toCharArray)
    finally in.close()
    ks
  }
}

object JsonHttpClient {
  def isTransient(code: Int): Boolean = code == 408 || code == 429 || code >= 500

  /** Bounded retries — sketch stand-in for cloud `RetryingHttpClient` / `RetryUtils.doRetryWithBackoff`. */
  def postWithRetry(
    client: JsonHttpClient,
    url: String,
    body: String,
    maxRetries: Int,
    initialBackoffMs: Long
  )(implicit ec: ExecutionContext): Future[Unit] = {
    def loop(attempt: Int, backoff: Long): Future[Unit] =
      client.postJson(url, body).transformWith {
        case scala.util.Success(HttpStatus(code, _)) if code == 201 || code == 200 =>
          Future.successful(())
        case scala.util.Success(HttpStatus(code, respBody)) if isTransient(code) && attempt < maxRetries =>
          Future {
            TimeUnit.MILLISECONDS.sleep(backoff)
          }.flatMap(_ => loop(attempt + 1, math.min(backoff * 2, 10_000L)))
        case scala.util.Success(HttpStatus(code, respBody)) =>
          Future.failed(
            UsageApiException(s"usage-api rejected ($code) $url: ${respBody.take(500)}", Some(code))
          )
        case scala.util.Failure(NonFatal(_)) if attempt < maxRetries =>
          Future {
            TimeUnit.MILLISECONDS.sleep(backoff)
          }.flatMap(_ => loop(attempt + 1, math.min(backoff * 2, 10_000L)))
        case scala.util.Failure(e) =>
          Future.failed(e)
      }
    loop(0, initialBackoffMs)
  }
}
