package io.quarkiverse.httptus.client.deployment;

import io.quarkiverse.httptus.client.runtime.TusClientProducer;
import io.quarkiverse.httptus.client.runtime.model.TusServerCapabilities;
import io.quarkiverse.httptus.client.runtime.model.TusUpload;
import io.quarkiverse.httptus.client.runtime.model.TusUploadProgress;
import io.quarkiverse.httptus.client.runtime.model.TusUploadResult;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;

class TusClientProcessor {

    private static final String FEATURE = "http-tus-client";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    @BuildStep
    AdditionalBeanBuildItem additionalBeans() {
        return AdditionalBeanBuildItem.unremovableOf(TusClientProducer.class);
    }

    @BuildStep
    ReflectiveClassBuildItem reflectiveModelClasses() {
        return ReflectiveClassBuildItem.builder(
                TusUpload.class, TusServerCapabilities.class, TusUploadResult.class, TusUploadProgress.class)
                .methods().fields().build();
    }
}
