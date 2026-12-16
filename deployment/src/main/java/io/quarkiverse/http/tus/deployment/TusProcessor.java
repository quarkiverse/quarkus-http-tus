package io.quarkiverse.http.tus.deployment;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import io.quarkiverse.http.tus.event.*;
import io.quarkiverse.http.tus.runtime.TusMethodOverrideFilter;
import io.quarkiverse.http.tus.runtime.TusResumableResponseFilter;
import io.quarkiverse.http.tus.runtime.TusUploadAuthorizer;
import io.quarkiverse.http.tus.runtime.TusUploadResource;
import io.quarkiverse.http.tus.runtime.UploadConcatenator;
import io.quarkiverse.http.tus.runtime.UploadEvents;
import io.quarkiverse.http.tus.runtime.UploadExpirationScheduler;
import io.quarkiverse.http.tus.runtime.UploadProgressService;
import io.quarkiverse.http.tus.runtime.UploadStoreStartup;
import io.quarkiverse.http.tus.runtime.UploadWriter;
import io.quarkiverse.http.tus.runtime.auth.TusAuthFilter;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkiverse.http.tus.runtime.health.TusHealthCheck;
import io.quarkiverse.http.tus.runtime.metrics.TusMetricsService;
import io.quarkiverse.http.tus.runtime.model.UploadProgress;
import io.quarkiverse.http.tus.runtime.ratelimit.TusRateLimitFilter;
import io.quarkiverse.http.tus.runtime.ratelimit.TusRateLimitService;
import io.quarkiverse.http.tus.runtime.sse.TusProgressResource;
import io.quarkiverse.http.tus.runtime.sse.TusSseEventBridge;
import io.quarkiverse.http.tus.runtime.sse.TusSseResource;
import io.quarkiverse.http.tus.runtime.sse.TusSseStreams;
import io.quarkiverse.http.tus.runtime.store.LocalFileUploadStore;
import io.quarkiverse.http.tus.spi.UploadInfo;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.AdditionalIndexedClassesBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.metrics.MetricsCapabilityBuildItem;
import io.quarkus.runtime.metrics.MetricsFactory;

class TusProcessor {

    private static final String FEATURE = "http-tus";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    @BuildStep
    ReflectiveClassBuildItem reflectiveClasses() {
        return ReflectiveClassBuildItem.builder(
                UploadInfo.class,
                UploadProgress.class,
                TusUploadCreatedEvent.class,
                TusChunkReceivedEvent.class,
                TusUploadCompletedEvent.class,
                TusUploadTerminatedEvent.class,
                TusConcatenationCompletedEvent.class).methods().fields().build();
    }

    /**
     * The runtime module deliberately ships no {@code META-INF/beans.xml}, so its classes are
     * not part of the application index. JAX-RS resources and providers must therefore be
     * indexed explicitly, and only when the corresponding feature is enabled — that is what
     * keeps the conditional registration below meaningful.
     */
    @BuildStep
    void indexedJaxRsClasses(TusBuildTimeConfig config,
            Capabilities capabilities,
            BuildProducer<AdditionalIndexedClassesBuildItem> producer) {
        List<String> classNames = new ArrayList<>();
        classNames.add(TusUploadResource.class.getName());
        classNames.add(TusResumableResponseFilter.class.getName());

        if (config.sseEnabled()) {
            classNames.add(TusSseResource.class.getName());
            classNames.add(TusProgressResource.class.getName());
        }
        if (config.authEnabled()) {
            classNames.add(TusAuthFilter.class.getName());
        }
        if (config.rateLimitEnabled()) {
            classNames.add(TusRateLimitFilter.class.getName());
        }
        if (config.methodOverrideEnabled()) {
            classNames.add(TusMethodOverrideFilter.class.getName());
        }
        if (config.healthEnabled() && capabilities.isPresent(Capability.SMALLRYE_HEALTH)) {
            classNames.add(TusHealthCheck.class.getName());
        }

        producer.produce(new AdditionalIndexedClassesBuildItem(classNames.toArray(new String[0])));
    }

    @BuildStep
    AdditionalBeanBuildItem tusCoreBeans() {
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(
                        TusUploadResource.class,
                        UploadWriter.class,
                        UploadConcatenator.class,
                        UploadEvents.class,
                        TusUploadAuthorizer.class,
                        TusResumableResponseFilter.class,
                        LocalFileUploadStore.class,
                        UploadProgressService.class,
                        UploadExpirationScheduler.class,
                        UploadStoreStartup.class,
                        TusRateLimitService.class)
                .build();
    }

    /**
     * TusMetricsService references Micrometer types directly and Micrometer is only a
     * compileOnly dependency, so it must not be registered in applications that do not
     * have the Micrometer extension — its event observers would fail to load.
     */
    @BuildStep
    AdditionalBeanBuildItem tusMetrics(Optional<MetricsCapabilityBuildItem> metrics) {
        if (metrics.isEmpty() || !metrics.get().metricsSupported(MetricsFactory.MICROMETER)) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(TusMetricsService.class)
                .build();
    }

    @BuildStep
    AdditionalBeanBuildItem tusSseBeans(TusBuildTimeConfig config) {
        if (!config.sseEnabled()) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(
                        TusSseStreams.class,
                        TusSseEventBridge.class,
                        TusSseResource.class,
                        TusProgressResource.class)
                .build();
    }

    @BuildStep
    AdditionalBeanBuildItem tusHealthCheck(TusBuildTimeConfig config, Capabilities capabilities) {
        if (!config.healthEnabled() || !capabilities.isPresent(Capability.SMALLRYE_HEALTH)) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(TusHealthCheck.class)
                .build();
    }

    @BuildStep
    AdditionalBeanBuildItem tusRateLimitFilter(TusBuildTimeConfig config) {
        if (!config.rateLimitEnabled()) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(TusRateLimitFilter.class)
                .build();
    }

    @BuildStep
    AdditionalBeanBuildItem tusMethodOverrideFilter(TusBuildTimeConfig config) {
        if (!config.methodOverrideEnabled()) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(TusMethodOverrideFilter.class)
                .build();
    }

    @BuildStep
    AdditionalBeanBuildItem tusAuthFilter(TusBuildTimeConfig config) {
        if (!config.authEnabled()) {
            return new AdditionalBeanBuildItem.Builder().build();
        }
        return AdditionalBeanBuildItem.builder()
                .setUnremovable()
                .addBeanClasses(TusAuthFilter.class)
                .build();
    }
}
