//! # WASI OpenTelemetry Plugin
//! This module implements an OpenTelemetry plugin for the wasmCloud runtime,
//! providing the `wasi:otel@0.2.0-rc.2` interfaces.

mod convert;
mod value;

pub use convert::otel_span_context_to_wit;
use convert::{
    convert_span_data, convert_wasi_log_record, extract_counter_values, extract_gauge_values,
    summarize_resource_metrics, summarize_span_data,
};

use anyhow::{Context as _, anyhow, bail};
use opentelemetry::logs::{Logger, LoggerProvider};
use opentelemetry::trace::{SpanContext, TraceContextExt};
use opentelemetry::{Key, KeyValue};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{BatchLogProcessor, LogExporter, SdkLoggerProvider};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{BatchSpanProcessor, SpanProcessor};
use opentelemetry_semantic_conventions::resource::{
    SERVICE_INSTANCE_ID, SERVICE_NAME, SERVICE_NAMESPACE,
};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use wasmtime::component::Access;

use crate::engine::ctx::{ActiveCtx, SharedCtx, extract_active_ctx};
use crate::engine::workload::WorkloadComponent;
use crate::plugin::{HostPlugin, WitInterfaces, WorkloadItem, WorkloadTracker};
use crate::wit::{WitInterface, WitWorld};

pub(crate) const WASI_OTEL_ID: &str = "wasi-otel";

/// How long a guest's metrics export waits for the host to flush it.
const METRICS_FLUSH_BUDGET: Duration = Duration::from_secs(5);

mod bindings {
    wasmtime::component::bindgen!({
        world: "otel",
        imports: {
            // These two need the store to learn which guest task is calling.
            "wasi:otel/tracing.outer-span-context": store | trappable,
            "wasi:otel/tracing.on-end": store | trappable,
            default: async | trappable,
        },
    });
}

use bindings::wasi::otel::tracing::{SpanContext as WitSpanContext, TraceFlags as WitTraceFlags};

/// Configuration for the [`WasiOtel`] plugin.
///
/// Construct via [`WasiOtelConfig::builder`] (or [`Default::default`]) to
/// stay forward-compatible with new fields.
///
/// # Examples
///
/// ```
/// use wash_runtime::plugin::wasi_otel::WasiOtelConfig;
///
/// let cfg = WasiOtelConfig::builder()
///     .service_name("my-service")
///     .build();
/// assert_eq!(cfg.service_name.as_deref(), Some("my-service"));
/// ```
#[derive(Clone, Debug, bon::Builder)]
#[non_exhaustive]
pub struct WasiOtelConfig {
    /// `service.name` resource attribute attached to all exported spans,
    /// metrics, and logs. When unset, each component's spans carry the
    /// component's name, and for metrics and logs the environment names the
    /// service, as it does for the host's own telemetry: `service.name` in
    /// `OTEL_RESOURCE_ATTRIBUTES`, else `OTEL_SERVICE_NAME`. With neither, it is
    /// the plugin id (`wasi-otel`).
    #[builder(into)]
    pub service_name: Option<String>,
    /// Creates the span processor of each bound component. When unset, spans
    /// are exported in batches to the configured OTLP endpoint.
    pub span_processor_factory: Option<Arc<dyn WasiOtelSpanProcessorFactory>>,
}

impl Default for WasiOtelConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Creates the span processor of a bound component.
pub trait WasiOtelSpanProcessorFactory: Send + Sync + std::fmt::Debug + 'static {
    /// Creates a processor for spans that belong to `resource`.
    ///
    /// The processor's `on_end` runs on a Tokio worker for every guest span, so
    /// it must not block, as [`SpanProcessor`] already asks. It is flushed and
    /// shut down on a blocking thread when the component's workload unbinds.
    fn create(&self, resource: &Resource) -> Box<dyn SpanProcessor>;
}

type SpanProcessors = WorkloadTracker<(), Box<dyn SpanProcessor>>;

/// One running total a guest instance reports.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CumulativeSeries {
    scope: String,
    name: String,
    attributes: Vec<(String, String)>,
}

/// How many series one guest instance can have the host remember. The guest
/// picks the names and attributes, so a guest could otherwise grow this forever.
const MAX_CUMULATIVE_SERIES: usize = 4_096;

/// How many bytes of series names and attributes one guest instance can have
/// the host remember. The series limit alone leaves each key's size unbounded.
const MAX_CUMULATIVE_BYTES: usize = 1 << 20;

impl CumulativeSeries {
    fn bytes(&self) -> usize {
        self.scope.len()
            + self.name.len()
            + self
                .attributes
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
    }
}

/// The last total each series reported, kept per guest instance on its store,
/// so the totals last exactly as long as the instance reporting them.
#[derive(Debug, Default)]
pub(crate) struct CumulativeTotals {
    series: BTreeMap<CumulativeSeries, ((u64, u32), f64)>,
    bytes: usize,
    warned_full: bool,
}

impl CumulativeTotals {
    /// What to add to the host's instrument for `counter`, whose SDK treats
    /// every `add` as an increment: a delta as it is, a total as its growth.
    /// An up-down total always adds its change, so a restarted series replaces
    /// its old level instead of stacking on it.
    /// `None` for a non-finite value, or a new series past the limits: it has
    /// no remembered total, so adding its total on every export would count it
    /// repeatedly.
    fn increment(&mut self, counter: &convert::CounterValue) -> Option<f64> {
        if !counter.value.is_finite() {
            return None;
        }
        let Some(start) = counter.series_start else {
            return Some(counter.value);
        };
        // Keyed on the decoded values, as the SDK's series are: two encodings
        // of one value must share a total.
        let mut attributes: Vec<(String, String)> = counter
            .attributes
            .iter()
            .map(|kv| (kv.key.to_string(), format!("{:?}", kv.value)))
            .collect();
        attributes.sort();
        let series = CumulativeSeries {
            scope: counter.scope.clone(),
            name: counter.name.clone(),
            attributes,
        };
        let bytes = series.bytes();
        let fits = self.series.len() < MAX_CUMULATIVE_SERIES
            && self.bytes.saturating_add(bytes) <= MAX_CUMULATIVE_BYTES;
        match self.series.entry(series) {
            Entry::Occupied(mut last) => {
                let (last_start, last_total) = last.insert((start, counter.value));
                let growth = counter.value - last_total;
                if counter.is_monotonic && (last_start != start || growth < 0.0) {
                    Some(counter.value)
                } else {
                    Some(growth)
                }
            }
            Entry::Vacant(slot) if fits => {
                slot.insert((start, counter.value));
                self.bytes += bytes;
                Some(counter.value)
            }
            Entry::Vacant(slot) => {
                if !self.warned_full {
                    self.warned_full = true;
                    tracing::warn!(
                        metric = %slot.key().name.chars().take(128).collect::<String>(),
                        series_limit = MAX_CUMULATIVE_SERIES,
                        bytes_limit = MAX_CUMULATIVE_BYTES,
                        "a guest instance reported too many cumulative metric series; dropping new ones"
                    );
                }
                None
            }
        }
    }
}

/// The outcome of the latest metrics flush.
#[derive(Default)]
struct LastFlush {
    /// The newest request whose values the flush included.
    covers: u64,
    error: Option<String>,
}

/// WASI OpenTelemetry Plugin
pub struct WasiOtel {
    config: WasiOtelConfig,
    /// What every provider carries, read from the environment once.
    resource: OnceLock<Resource>,
    /// The span processor of each bound component. Spans go straight to it
    /// rather than through a tracer of the host's, which would replace their
    /// identity, timestamps and scope.
    span_processors: std::sync::RwLock<SpanProcessors>,
    /// Meter provider for metrics export
    meter_provider: Arc<RwLock<Option<SdkMeterProvider>>>,
    logger_provider: Arc<RwLock<Option<SdkLoggerProvider>>>,
    /// Numbers the requests to flush metrics.
    flush_requests: AtomicU64,
    /// Locked for as long as a metrics flush is running.
    last_flush: Arc<Mutex<LastFlush>>,
    flush_budget: Duration,
}

impl Default for WasiOtel {
    fn default() -> Self {
        Self::new(WasiOtelConfig::default())
    }
}

impl WasiOtel {
    /// Creates a plugin with explicit configuration.
    pub fn new(config: WasiOtelConfig) -> Self {
        Self {
            config,
            resource: OnceLock::new(),
            span_processors: std::sync::RwLock::default(),
            meter_provider: Arc::new(RwLock::new(None)),
            logger_provider: Arc::new(RwLock::new(None)),
            flush_requests: AtomicU64::new(0),
            last_flush: Arc::default(),
            flush_budget: METRICS_FLUSH_BUDGET,
        }
    }

    /// Flushes `provider` on a blocking thread, because the flush waits for an
    /// export that needs this runtime to make progress.
    ///
    /// One flush runs at a time, and the callers that queue behind it share the
    /// next one, so a caller waits for at most two. A flush that outlasts the
    /// budget cannot be cancelled: it keeps its thread and the lock until it
    /// returns, so later calls time out instead of blocking more threads.
    async fn flush_metrics(&self, provider: SdkMeterProvider) -> anyhow::Result<()> {
        let request = self.flush_requests.fetch_add(1, Ordering::SeqCst) + 1;
        let flush = async {
            let mut last = self.last_flush.clone().lock_owned().await;
            if last.covers < request {
                // Read before flushing: every request up to this one has
                // already recorded its values.
                let covers = self.flush_requests.load(Ordering::SeqCst);
                last = tokio::task::spawn_blocking(move || {
                    last.error = provider.force_flush().err().map(|e| e.to_string());
                    last.covers = covers;
                    last
                })
                .await?;
            }
            match &last.error {
                Some(error) => Err(anyhow!("{error}")),
                None => Ok(()),
            }
        };
        tokio::time::timeout(self.flush_budget, flush)
            .await
            .with_context(|| format!("timed out after {:?}", self.flush_budget))?
    }

    /// Flushes and shuts down the providers and every component's span
    /// processor, waiting at most `budget`.
    async fn shut_down_providers(&self, budget: Duration) {
        let span_processors = std::mem::take(
            &mut *self
                .span_processors
                .write()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let mut shutdowns: Vec<Shutdown> = span_processors
            .workloads
            .into_values()
            .flat_map(|workload| workload.components.into_values())
            .map(span_processor_shutdown)
            .collect();
        if let Some(provider) = self.logger_provider.write().await.take() {
            shutdowns.push(Box::new(move || provider.shutdown()));
        }
        if let Some(provider) = self.meter_provider.write().await.take() {
            shutdowns.push(Box::new(move || provider.shutdown()));
        }
        shut_down(shutdowns, budget).await;
    }
}

type Shutdown = Box<dyn FnOnce() -> OTelSdkResult + Send>;

fn span_processor_shutdown(processor: Box<dyn SpanProcessor>) -> Shutdown {
    Box::new(move || {
        let flushed = processor.force_flush();
        processor.shutdown().and(flushed)
    })
}

/// Runs `shutdowns`, waiting at most `budget` for all of them.
///
/// Flushing and shutting down block until the exporters, which need this
/// runtime, are done. Each gets its own blocking thread, so one stuck exporter
/// does not keep the others from draining.
async fn shut_down(shutdowns: Vec<Shutdown>, budget: Duration) {
    let shutdowns: Vec<_> = shutdowns
        .into_iter()
        .map(tokio::task::spawn_blocking)
        .collect();
    let drained = async {
        for shutdown in shutdowns {
            match shutdown.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "failed to shut down an OTel exporter"),
                Err(error) => tracing::warn!(%error, "an OTel exporter's shutdown did not finish"),
            }
        }
    };
    if tokio::time::timeout(budget, drained).await.is_err() {
        tracing::warn!(?budget, "timed out shutting down the OTel exporters");
    }
}

impl WasiOtel {
    fn resource(&self) -> &Resource {
        self.resource.get_or_init(|| {
            crate::observability::otel::workload_resource(
                self.config.service_name.as_deref(),
                WASI_OTEL_ID,
            )
        })
    }

    /// The instrumentation scope name of the host's logger.
    fn scope_name(&self) -> String {
        self.config
            .service_name
            .clone()
            .unwrap_or_else(|| WASI_OTEL_ID.to_string())
    }

    /// What a component's spans carry: the environment's attributes under the
    /// component's own identity.
    ///
    /// `OTEL_SERVICE_NAME` names the host, so unlike the other signals an
    /// unconfigured component is named after itself.
    fn component_resource(&self, component: &WorkloadComponent) -> Resource {
        let service_name = self
            .config
            .service_name
            .as_deref()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(component.name());
        Resource::builder_empty()
            .with_attributes(
                self.resource()
                    .iter()
                    .map(|(key, value)| KeyValue::new(key.clone(), value.clone())),
            )
            .with_attributes([
                KeyValue::new(SERVICE_NAME, service_name.to_string()),
                KeyValue::new(
                    SERVICE_NAMESPACE,
                    component.workload_namespace().to_string(),
                ),
                KeyValue::new(SERVICE_INSTANCE_ID, component.workload_id().to_string()),
                KeyValue::new(
                    "wasmcloud.workload.name",
                    component.workload_name().to_string(),
                ),
                KeyValue::new("wasmcloud.component.name", component.name().to_string()),
                KeyValue::new("wasmcloud.component.id", component.id().to_string()),
            ])
            .build()
    }

    /// The processor for a component's spans, or `None` when nothing collects
    /// them.
    fn build_span_processor(
        &self,
        resource: &Resource,
    ) -> anyhow::Result<Option<Box<dyn SpanProcessor>>> {
        if let Some(factory) = &self.config.span_processor_factory {
            return Ok(Some(factory.create(resource)));
        }
        if !crate::observability::otel::otel_traces_enabled() {
            return Ok(None);
        }
        let exporter = crate::observability::otel::build_span_exporter()
            .context("failed to create span exporter")?;
        let mut processor = BatchSpanProcessor::builder(exporter).build();
        processor.set_resource(resource);
        Ok(Some(Box::new(processor)))
    }

    /// Starts collecting the spans of `component`.
    fn track_spans(&self, component: &WorkloadComponent) -> anyhow::Result<()> {
        let resource = self.component_resource(component);
        if let Some(processor) = self.build_span_processor(&resource)? {
            self.span_processors
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .add_component(component, processor);
        }
        Ok(())
    }

    /// Hands `component_id`'s processor a span its guest ended while running
    /// under the host span `caller`.
    fn end_span(
        &self,
        component_id: &str,
        span: bindings::wasi::otel::tracing::SpanData,
        caller: &SpanContext,
    ) {
        let processors = self
            .span_processors
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(processor) = processors.get_component_data(component_id) else {
            tracing::debug!(component_id, "no span processor for the component");
            return;
        };
        match convert_span_data(span, caller) {
            Some(span) => processor.on_end(span),
            None => tracing::warn!(
                component_id,
                "dropping a guest span without a valid trace and span id"
            ),
        }
    }

    fn build_logger_provider(&self, exporter: impl LogExporter + 'static) -> SdkLoggerProvider {
        SdkLoggerProvider::builder()
            .with_log_processor(BatchLogProcessor::builder(exporter).build())
            .with_resource(self.resource().clone())
            .build()
    }

    fn build_meter_provider(&self, exporter: impl PushMetricExporter) -> SdkMeterProvider {
        SdkMeterProvider::builder()
            .with_periodic_exporter(exporter)
            .with_resource(self.resource().clone())
            .build()
    }
}

#[async_trait::async_trait]
impl HostPlugin for WasiOtel {
    fn id(&self) -> &'static str {
        WASI_OTEL_ID
    }

    fn world(&self) -> WitWorld {
        WitWorld {
            imports: HashSet::from([WitInterface::from(
                "wasi:otel/types,tracing,metrics,logs@0.2.0-rc.2",
            )]),
            ..Default::default()
        }
    }

    async fn start(&self) -> anyhow::Result<()> {
        use crate::observability::otel;

        // TODO: thread per-target endpoints (host vs workload) through `WasiOtelConfig`
        // so platform telemetry and application telemetry can ship to different backends.

        // Per signal, on the same rule the host's own providers follow: a signal
        // with no endpoint configured gets no exporter, rather than a batch
        // processor retrying against the OTLP default for the life of the
        // process. A guest's `wasi:otel` calls for that signal become no-ops,
        // which is what an unconfigured host should do with them.
        //
        // Built through the shared builders, so a workload's telemetry honors
        // `OTEL_EXPORTER_OTLP_PROTOCOL` and reaches the same collector the
        // host's own does.
        let logger_provider = if otel::otel_logs_enabled() {
            let exporter = otel::build_log_exporter()
                .map_err(|e| anyhow::anyhow!("Failed to create log exporter: {e}"))?;
            Some(self.build_logger_provider(exporter))
        } else {
            None
        };
        let meter_provider = if otel::otel_metrics_enabled() {
            let exporter = otel::build_metric_exporter()
                .map_err(|e| anyhow::anyhow!("Failed to create metric exporter: {e}"))?;
            Some(self.build_meter_provider(exporter))
        } else {
            None
        };

        // Which signals a workload can export, on the same per-signal rule the
        // host's own providers follow. Where each one goes is reported once, by
        // `observability::log_configuration`, for the same endpoints.
        tracing::info!(
            traces = self.config.span_processor_factory.is_some() || otel::otel_traces_enabled(),
            logs = logger_provider.is_some(),
            metrics = meter_provider.is_some(),
            "Starting WASI OTel plugin"
        );

        *self.logger_provider.write().await = logger_provider;
        *self.meter_provider.write().await = meter_provider;

        tracing::info!("WASI OTel plugin started");
        Ok(())
    }

    async fn on_workload_item_bind<'a>(
        &self,
        component_handle: &mut WorkloadItem<'a>,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        // Add all wasi:otel interfaces to linker
        bindings::wasi::otel::types::add_to_linker::<_, SharedCtx>(
            component_handle.linker()?,
            extract_active_ctx,
        )?;
        bindings::wasi::otel::tracing::add_to_linker::<_, SharedCtx>(
            component_handle.linker()?,
            extract_active_ctx,
        )?;
        bindings::wasi::otel::metrics::add_to_linker::<_, SharedCtx>(
            component_handle.linker()?,
            extract_active_ctx,
        )?;
        bindings::wasi::otel::logs::add_to_linker::<_, SharedCtx>(
            component_handle.linker()?,
            extract_active_ctx,
        )?;

        let WorkloadItem::Component(component_handle) = component_handle else {
            bail!("Service can not be tracked");
        };

        self.track_spans(component_handle)?;

        tracing::debug!(
            component_id = component_handle.id(),
            "WASI OTel interfaces bound to component"
        );
        Ok(())
    }

    async fn on_workload_unbind(
        &self,
        workload_id: &str,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        let removed = self
            .span_processors
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .take_workload(workload_id);
        if let Some(workload) = removed {
            let shutdowns = workload
                .components
                .into_values()
                .map(span_processor_shutdown)
                .collect();
            shut_down(shutdowns, crate::timeouts::plugin_stop()).await;
        }
        tracing::debug!(workload_id, "WASI OTel unbound from workload");
        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        tracing::info!("Stopping WASI OTel plugin");

        self.shut_down_providers(crate::timeouts::plugin_stop())
            .await;

        tracing::info!("WASI OTel plugin stopped");
        Ok(())
    }
}

// OTel Logs
impl<'a> bindings::wasi::otel::logs::Host for ActiveCtx<'a> {
    async fn on_emit(
        &mut self,
        data: bindings::wasi::otel::logs::LogRecord,
    ) -> wasmtime::Result<()> {
        // Guest warnings and errors stay visible in the host log even with no
        // OTel logs exporter; lower severities are per-request noise. The
        // ranges match the severity mapping in `convert_wasi_log_record`.
        match data.severity_number {
            Some(17..=24) => tracing::error!(?data, "emitting log record"),
            Some(13..=16) => tracing::warn!(?data, "emitting log record"),
            _ => tracing::debug!(?data, "emitting log record"),
        }
        if let Ok(plugin) = self.ctx.try_get_plugin::<WasiOtel>(WASI_OTEL_ID) {
            let provider = plugin.logger_provider.read().await;

            if let Some(ref provider) = *provider {
                let logger = provider.logger(plugin.scope_name());
                let mut otel_record = logger.create_log_record();
                let service_name = plugin
                    .resource()
                    .get(&Key::from_static_str(SERVICE_NAME))
                    .map(|name| name.to_string())
                    .unwrap_or_default();
                convert_wasi_log_record(data, &mut otel_record, service_name);
                logger.emit(otel_record);
            }
        }
        Ok(())
    }
}

// OTel Metrics
impl<'a> bindings::wasi::otel::metrics::Host for ActiveCtx<'a> {
    async fn export(
        &mut self,
        resource_metrics: bindings::wasi::otel::metrics::ResourceMetrics,
    ) -> wasmtime::Result<Result<(), bindings::wasi::otel::metrics::Error>> {
        if let Ok(plugin) = self.ctx.try_get_plugin::<WasiOtel>(WASI_OTEL_ID) {
            // The summary formats a string per metric, so it is built only when
            // something will print it; this runs on every guest export.
            if tracing::enabled!(tracing::Level::DEBUG) {
                let summary = summarize_resource_metrics(&resource_metrics);
                tracing::debug!(
                    total_scopes = summary.total_scopes,
                    total_metrics = summary.total_metrics,
                    metric_names = ?summary.metric_names,
                    "Processing WASI resource metrics"
                );
            }

            // Cloned so that the lock is not held while the flush is awaited.
            let provider = plugin.meter_provider.read().await.clone();
            if let Some(provider) = provider {
                use opentelemetry::metrics::MeterProvider;
                let meter = provider.meter("wasi-otel");

                // Record gauge values
                for (name, value, attrs) in extract_gauge_values(&resource_metrics) {
                    let gauge = meter.f64_gauge(name).build();
                    gauge.record(value, &attrs);
                }

                // Record counter values
                for counter in extract_counter_values(&resource_metrics) {
                    let Some(increment) = self.ctx.cumulative_totals.increment(&counter) else {
                        continue;
                    };
                    if counter.is_monotonic {
                        let instrument = meter.f64_counter(counter.name).build();
                        instrument.add(increment, &counter.attributes);
                    } else {
                        let instrument = meter.f64_up_down_counter(counter.name).build();
                        instrument.add(increment, &counter.attributes);
                    }
                }

                // Force flush to export recorded metrics
                if let Err(e) = plugin.flush_metrics(provider).await {
                    tracing::warn!(error = %e, "Failed to flush metrics");
                    return Ok(Err(format!("Failed to flush metrics: {e}")));
                }

                tracing::debug!(
                    total_metrics = resource_metrics
                        .scope_metrics
                        .iter()
                        .map(|scope| scope.metrics.len())
                        .sum::<usize>(),
                    "Successfully processed WASI metrics"
                );
            } else {
                tracing::warn!("Meter provider not initialized");
                return Ok(Err("Meter provider not initialized".to_string()));
            }
        }

        Ok(Ok(()))
    }
}

// OTel Tracing
impl<'a> bindings::wasi::otel::tracing::Host for ActiveCtx<'a> {
    async fn on_start(
        &mut self,
        span_context: bindings::wasi::otel::tracing::SpanContext,
    ) -> wasmtime::Result<()> {
        // Log the span start - the actual span is managed by the guest
        tracing::debug!(
            trace_id = %span_context.trace_id,
            span_id = %span_context.span_id,
            is_remote = span_context.is_remote,
            "WASI span started"
        );
        Ok(())
    }
}

impl<T: Send> bindings::wasi::otel::tracing::HostWithStore<T> for SharedCtx {
    fn on_end(
        mut host: Access<'_, T, Self>,
        span_data: bindings::wasi::otel::tracing::SpanData,
    ) -> wasmtime::Result<()> {
        let caller = calling_span_context(&mut host);
        let ctx = host.get();
        if let Ok(plugin) = ctx.try_get_plugin::<WasiOtel>(WASI_OTEL_ID) {
            // The summary clones the span's names and IDs, so it is built only
            // when something will print it; this runs on every guest span.
            if tracing::enabled!(tracing::Level::DEBUG) {
                let summary = summarize_span_data(&span_data);
                tracing::debug!(
                    name = %summary.name,
                    trace_id = %summary.trace_id,
                    span_id = %summary.span_id,
                    parent_span_id = %summary.parent_span_id,
                    kind = %summary.kind,
                    status = %summary.status,
                    attribute_count = summary.attribute_count,
                    event_count = summary.event_count,
                    link_count = summary.link_count,
                    "Processing WASI span end"
                );
            }
            plugin.end_span(&ctx.component_id, span_data, &caller);
        }
        Ok(())
    }

    fn outer_span_context(mut host: Access<'_, T, Self>) -> wasmtime::Result<WitSpanContext> {
        let span_context = calling_span_context(&mut host);
        if span_context.is_valid() {
            tracing::debug!(
                trace_id = %span_context.trace_id(),
                span_id = %span_context.span_id(),
                "Returning outer span context"
            );
            Ok(otel_span_context_to_wit(&span_context))
        } else {
            tracing::debug!("No valid outer span context available");
            Ok(WitSpanContext {
                trace_id: String::new(),
                span_id: String::new(),
                trace_flags: WitTraceFlags::empty(),
                is_remote: false,
                trace_state: vec![],
            })
        }
    }
}

/// The context of the host span that invoked the calling guest task.
fn calling_span_context<T>(host: &mut Access<'_, T, SharedCtx>) -> SpanContext {
    crate::engine::guest_trace::current(host)
        .context()
        .span()
        .span_context()
        .clone()
}

impl<'a> bindings::wasi::otel::types::Host for ActiveCtx<'a> {}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod contract_tests;
