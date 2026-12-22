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

/// Request and client builders for [Read][crate::client::Read].
pub type ClientBuilder = crate::ClientBuilder<client::Factory, gaxi::options::Credentials>;

pub use crate::write::generated::gapic_storage::builder::read::{
    CreateReadSession, ReadRows, SplitReadStream,
};

pub(crate) mod client {
    use crate::read::client::Read;

    pub struct Factory;

    impl crate::ClientFactory for Factory {
        type Client = Read;
        type Credentials = gaxi::options::Credentials;

        async fn build(
            self,
            config: gaxi::options::ClientConfig,
        ) -> crate::ClientBuilderResult<Self::Client> {
            Self::Client::new(config).await
        }
    }
}
