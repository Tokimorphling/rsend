//! Insert peer address into a `certain_map` context store.
//!
//! Mirrors monolake `ContextService`: outermost layer on the accept path.

use std::{marker::PhantomData, net::SocketAddr};

use certain_map::Handler;
use rsend_core::context::PeerAddr;
use service_async::{
    layer::{layer_fn, FactoryLayer},
    AsyncMakeService, MakeService, ParamSet, Service,
};

/// Request shape after accept: `(stream, peer_addr)`.
pub type Accept<S, A> = (S, A);

/// Inserts [`PeerAddr`] into `CXStore` then forwards `(stream, full_context)`.
#[derive(Debug)]
pub struct ContextService<CXStore, T> {
    pub inner: T,
    pub ctx: PhantomData<CXStore>,
}

impl<CXStore, T: Clone> Clone for ContextService<CXStore, T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            ctx: PhantomData,
        }
    }
}

impl<S, T, CXStore, Resp, Err> Service<Accept<S, SocketAddr>> for ContextService<CXStore, T>
where
    CXStore: Default + Handler,
    for<'a> CXStore::Hdr<'a>: ParamSet<PeerAddr>,
    for<'a> T: Service<
            (
                S,
                <CXStore::Hdr<'a> as ParamSet<PeerAddr>>::Transformed,
            ),
            Response = Resp,
            Error = Err,
        >,
{
    type Response = Resp;
    type Error = Err;

    async fn call(&self, (stream, addr): Accept<S, SocketAddr>) -> Result<Self::Response, Self::Error> {
        let mut store = CXStore::default();
        let hdr = store.handler();
        let hdr = hdr.param_set(PeerAddr(addr));
        self.inner.call((stream, hdr)).await
    }
}

impl<CX, F> ContextService<CX, F> {
    pub fn layer<C>() -> impl FactoryLayer<C, F, Factory = Self> {
        layer_fn(|_: &C, inner| ContextService {
            inner,
            ctx: PhantomData,
        })
    }
}

impl<CXStore, F: MakeService> MakeService for ContextService<CXStore, F> {
    type Service = ContextService<CXStore, F::Service>;
    type Error = F::Error;

    fn make_via_ref(&self, old: Option<&Self::Service>) -> Result<Self::Service, Self::Error> {
        Ok(ContextService {
            ctx: PhantomData,
            inner: self.inner.make_via_ref(old.map(|o| &o.inner))?,
        })
    }
}

impl<CXStore, F: AsyncMakeService> AsyncMakeService for ContextService<CXStore, F> {
    type Service = ContextService<CXStore, F::Service>;
    type Error = F::Error;

    async fn make_via_ref(
        &self,
        old: Option<&Self::Service>,
    ) -> Result<Self::Service, Self::Error> {
        Ok(ContextService {
            ctx: PhantomData,
            inner: self.inner.make_via_ref(old.map(|o| &o.inner)).await?,
        })
    }
}
