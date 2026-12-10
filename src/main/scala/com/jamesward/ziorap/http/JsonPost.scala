package com.jamesward.ziorap.http

import zio.*
import zio.http.*
import zio.schema.Schema
import zio.schema.codec.JsonCodec.schemaBasedBinaryCodec

/** Why a JSON POST to a RAP peer did not get a 200. */
enum DeliveryError:
  /** A 4xx: the peer refused the message, so it is never retried. */
  case Rejected(url: URL, status: Status, body: String)

  /** A 5xx or other non-200 status, after any retries. */
  case Failed(url: URL, status: Status, body: String)

  /** No response: connection refused, reset or timed out, after any retries. */
  case Unreachable(url: URL, cause: Throwable)

  def retryable: Boolean = this match
    case _: Rejected    => false
    case _: Failed      => true
    case _: Unreachable => true

  def message: String = this match
    case Rejected(url, status, body) => s"$url rejected the request with ${status.code}: $body"
    case Failed(url, status, body)   => s"$url failed with ${status.code}: $body"
    case Unreachable(url, cause)     => s"$url is unreachable: ${cause.getMessage}"

/** How to retry 5xx and unreachable peers, per the spec's "exponential backoff". */
final case class RetryPolicy(schedule: Schedule[Any, Any, Any])

object RetryPolicy:
  val default: RetryPolicy = RetryPolicy(Schedule.exponential(200.millis) && Schedule.recurs(5))
  val none: RetryPolicy    = RetryPolicy(Schedule.stop)

object JsonPost:

  /** POSTs `body` as JSON; only a 200 counts as delivered. */
  def apply[A: Schema](client: Client, url: URL, body: A, retry: RetryPolicy): IO[DeliveryError, Unit] =
    once(client, url, Body.from(body))
      .retry(retry.schedule && Schedule.recurWhile[DeliveryError](_.retryable))

  private def once(client: Client, url: URL, body: Body): IO[DeliveryError, Unit] =
    client
      .batched(Request.post(url, body).addHeader(Header.ContentType(MediaType.application.json)))
      .mapError(DeliveryError.Unreachable(url, _))
      .flatMap: response =>
        if response.status.code == 200 then ZIO.unit
        else
          response.body.asString
            // The body only adds detail to the error; the status alone decides what happens.
            .catchAllCause(c => ZIO.logDebugCause(s"could not read the error body from $url", c).as(""))
            .flatMap: text =>
              if response.status.isClientError then ZIO.fail(DeliveryError.Rejected(url, response.status, text))
              else ZIO.fail(DeliveryError.Failed(url, response.status, text))
