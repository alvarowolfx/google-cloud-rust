// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::RequestOptions;
use crate::write::generated::gapic_storage::client::Read as GapicRead;
use std::sync::Arc;

/// Implements a client for the BigQuery Storage API.
///
/// # Example
/// ```
/// # use google_cloud_bigquery::client::Read;
/// async fn sample() -> anyhow::Result<()> {
///     let client = Read::builder().build().await?;
///     let response = client.create_read_session()
///         /* set fields */
///         .send().await?;
///     println!("response {:?}", response);
///     Ok(())
/// }
/// ```
///
/// # Service Description
///
/// BigQuery Read API.
///
/// The Read API can be used to read data from BigQuery.
///
/// # Configuration
///
/// To configure `Read` use the `with_*` methods in the type returned
/// by [builder()][Read::builder]. The default configuration should
/// work for most applications. Common configuration changes include
///
/// * [with_endpoint()]: by default this client uses the global default endpoint
///   (`https://bigquerystorage.googleapis.com`). Applications using regional
///   endpoints or running in restricted networks (e.g. a network configured
///   with [Private Google Access with VPC Service Controls]) may want to
///   override this default.
/// * [with_credentials()]: by default this client uses
///   [Application Default Credentials]. Applications using custom
///   authentication may need to override this default.
///
/// [with_endpoint()]: crate::builder::read::ClientBuilder::with_endpoint
/// [with_credentials()]: crate::builder::read::ClientBuilder::with_credentials
/// [Private Google Access with VPC Service Controls]: https://cloud.google.com/vpc-service-controls/docs/private-connectivity
/// [Application Default Credentials]: https://cloud.google.com/docs/authentication#adc
///
/// # Pooling and Cloning
///
/// `Read` holds a connection pool internally, it is advised to
/// create one and reuse it. You do not need to wrap `Read` in
/// an [Rc](std::rc::Rc) or [Arc](std::sync::Arc) to reuse it, because it
/// already uses an `Arc` internally.
#[derive(Clone, Debug)]
pub struct Read {
    inner: GapicRead,
    default_options: RequestOptions,
}

impl Read {
    /// Returns a builder for [Read].
    ///
    /// ```
    /// # async fn sample() -> google_cloud_gax::client_builder::Result<()> {
    /// # use google_cloud_bigquery::client::Read;
    /// let client = Read::builder().build().await?;
    /// # Ok(()) }
    /// ```
    pub fn builder() -> crate::builder::read::ClientBuilder {
        crate::new_client_builder(crate::read::builder::client::Factory)
    }

    /// Creates a new client from the provided stub.
    ///
    /// The most common case for calling this function is in tests mocking the
    /// client's behavior. See the [mocking guide] for more information.
    ///
    /// [mocking guide]: https://docs.cloud.google.com/rust/docs/mocking
    pub fn from_stub<T>(stub: impl Into<Arc<T>>) -> Self
    where
        T: crate::stub::Read + 'static,
    {
        Self {
            inner: GapicRead::from_stub(stub),
            default_options: RequestOptions::default(),
        }
    }

    pub(crate) async fn new(
        config: gaxi::options::ClientConfig,
    ) -> crate::ClientBuilderResult<Self> {
        let mut default_options = RequestOptions::default();
        if let Some(retry_policy) = &config.retry_policy {
            default_options.set_retry_policy(retry_policy.clone());
        }
        if let Some(backoff_policy) = &config.backoff_policy {
            default_options.set_backoff_policy(backoff_policy.clone());
        }
        default_options.set_retry_throttler(config.retry_throttler.clone());

        let inner = GapicRead::new(config).await?;
        Ok(Self {
            inner,
            default_options,
        })
    }

    /// Creates a new read session. A read session divides the contents of a
    /// BigQuery table into one or more streams, which can then be used to read
    /// data from the table. The read session also specifies properties of the
    /// data to be read, such as a list of columns or a push-down filter describing
    /// the rows to be returned.
    ///
    /// A particular row can be read by at most one stream. When the caller has
    /// reached the end of each stream in the session, then all the data in the
    /// table has been read.
    ///
    /// Data is assigned to each stream such that roughly the same number of
    /// rows can be read from each stream. Because the server-side unit for
    /// assigning data is collections of rows, the API does not guarantee that
    /// each stream will return the same number or rows. Additionally, the
    /// limits are enforced based on the number of pre-filtered rows, so some
    /// filters can lead to lopsided assignments.
    ///
    /// Read sessions automatically expire 6 hours after they are created and do
    /// not require manual clean-up by the caller.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_bigquery::client::Read;
    /// use google_cloud_bigquery::Result;
    /// async fn sample(
    ///    client: &Read
    /// ) -> Result<()> {
    ///     let response = client.create_read_session()
    ///         /* set fields */
    ///         .send().await?;
    ///     println!("response {:?}", response);
    ///     Ok(())
    /// }
    /// ```
    pub fn create_read_session(&self) -> crate::builder::read::CreateReadSession {
        self.inner.create_read_session()
    }

    /// Reads rows from the stream in the format prescribed by the ReadSession.
    /// Each response contains one or more table rows, up to a maximum of 128 MB
    /// per response; read requests which attempt to read individual rows larger
    /// than 128 MB will fail.
    ///
    /// Each request also returns a set of stream statistics reflecting the current
    /// state of the stream.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_bigquery::client::Read;
    /// use google_cloud_bigquery::Result;
    /// async fn sample(
    ///    client: &Read
    /// ) -> Result<()> {
    ///     let mut resp_stream = client.read_rows()
    ///         /* set fields */
    ///         .send().await?;
    ///     while let Some(response) = resp_stream.next().await {
    ///         let response = response?;
    ///         println!("response {:?}", response);
    ///     }
    ///     Ok(())
    /// }
    /// ```
    pub fn read_rows(&self) -> crate::builder::read::ReadRows {
        self.inner
            .read_rows()
            .with_options(self.default_options.clone())
    }

    /// Splits a given `ReadStream` into two `ReadStream` objects. These
    /// `ReadStream` objects are referred to as the primary and the residual
    /// streams of the split. The original `ReadStream` can still be read from in
    /// the same manner as before. Both of the returned `ReadStream` objects can
    /// also be read from, and the rows returned by both child streams will be
    /// the same as the rows read from the original stream.
    ///
    /// Moreover, the two child streams will be allocated back-to-back in the
    /// original `ReadStream`. Concretely, it is guaranteed that for streams
    /// original, primary, and residual, that original[0-j] = primary[0-j] and
    /// original[j-n] = residual[0-m] once the streams have been read to
    /// completion.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_bigquery::client::Read;
    /// use google_cloud_bigquery::Result;
    /// async fn sample(
    ///    client: &Read
    /// ) -> Result<()> {
    ///     let response = client.split_read_stream()
    ///         /* set fields */
    ///         .send().await?;
    ///     println!("response {:?}", response);
    ///     Ok(())
    /// }
    /// ```
    pub fn split_read_stream(&self) -> crate::builder::read::SplitReadStream {
        self.inner.split_read_stream()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use crate::model::ReadRowsResponse;
    use crate::stub::Read as ReadStub;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_gax::backoff_policy::BackoffPolicy;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::options::RequestOptionsBuilder;
    use google_cloud_gax::retry_policy::RetryPolicy;
    use google_cloud_gax::retry_result::RetryResult;
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_gax::retry_throttler::RetryThrottler;
    use std::time::Duration;

    mockall::mock! {
        #[derive(Debug)]
        pub ReadStub {}
        impl ReadStub for ReadStub {
            async fn read_rows(
                &self,
                req: crate::model::ReadRowsRequest,
                options: RequestOptions,
            ) -> crate::Result<google_cloud_gax::streaming::ResponseStream<ReadRowsResponse>>;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub RetryPolicy {}
        impl RetryPolicy for RetryPolicy {
            fn on_error(&self, state: &RetryState, error: Error) -> RetryResult;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub BackoffPolicy {}
        impl BackoffPolicy for BackoffPolicy {
            fn on_failure(&self, state: &RetryState) -> Duration;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub RetryThrottler {}
        impl RetryThrottler for RetryThrottler {
            fn on_success(&mut self);
            fn on_retry_failure(&mut self, error: &RetryResult);
            fn throttle_retry_attempt(&self) -> bool;
        }
    }

    impl Read {
        pub(crate) fn with_stub<T>(self, stub: impl Into<Arc<T>>) -> Self
        where
            T: ReadStub + 'static,
        {
            Self {
                inner: GapicRead::from_stub(stub),
                default_options: self.default_options,
            }
        }
    }

    fn transient_error() -> Error {
        Error::service(
            Status::default()
                .set_code(Code::Unavailable)
                .set_message("try again"),
        )
    }

    #[tokio::test]
    async fn builder_into_reader_inherits_client_policies() -> anyhow::Result<()> {
        let mut mock = MockReadStub::new();
        mock.expect_read_rows()
            .times(2)
            .returning(|_, _| Err(transient_error()));

        let mut retry = MockRetryPolicy::new();
        let mut retry_seq = mockall::Sequence::new();
        retry
            .expect_on_error()
            .times(1)
            .in_sequence(&mut retry_seq)
            .returning(|_, e| RetryResult::Continue(e));
        retry
            .expect_on_error()
            .times(1)
            .in_sequence(&mut retry_seq)
            .returning(|_, e| RetryResult::Exhausted(Error::exhausted(e)));

        let mut backoff = MockBackoffPolicy::new();
        backoff
            .expect_on_failure()
            .times(1)
            .return_const(Duration::ZERO);

        let mut throttler = MockRetryThrottler::new();
        throttler
            .expect_on_retry_failure()
            .times(2)
            .return_const(());
        throttler
            .expect_throttle_retry_attempt()
            .times(1)
            .return_const(false);

        let client = Read::builder()
            .with_credentials(Anonymous::new().build())
            .with_retry_policy(retry)
            .with_backoff_policy(backoff)
            .with_retry_throttler(throttler)
            .build()
            .await?
            .with_stub(mock);

        let mut reader = client
            .read_rows()
            .set_read_stream("streams/1")
            .into_reader();

        let err = reader
            .next()
            .await
            .expect("should return error")
            .expect_err("should exhaust inherited client retry policy");
        assert!(err.is_exhausted(), "{err:?}");
        assert!(reader.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn read_rows_request_options_override_client_policies() -> anyhow::Result<()> {
        let mut mock = MockReadStub::new();
        mock.expect_read_rows()
            .times(1)
            .returning(|_, _| Err(transient_error()));

        let mut client_retry = MockRetryPolicy::new();
        client_retry.expect_on_error().never();

        let mut override_retry = MockRetryPolicy::new();
        override_retry
            .expect_on_error()
            .times(1)
            .returning(|_, e| RetryResult::Exhausted(Error::exhausted(e)));

        let client = Read::builder()
            .with_credentials(Anonymous::new().build())
            .with_retry_policy(client_retry)
            .build()
            .await?
            .with_stub(mock);

        let mut reader = client
            .read_rows()
            .set_read_stream("streams/1")
            .with_retry_policy(override_retry)
            .into_reader();

        let err = reader
            .next()
            .await
            .expect("should return error")
            .expect_err("should exhaust per-request retry policy");
        assert!(err.is_exhausted(), "{err:?}");
        Ok(())
    }
}
