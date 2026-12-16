package io.quarkiverse.http.tus.client.deployment;

import io.quarkiverse.http.tus.client.model.TusServerCapabilities;
import io.quarkiverse.http.tus.client.model.TusUpload;
import io.quarkiverse.http.tus.client.model.TusUploadProgress;
import io.quarkiverse.http.tus.client.model.TusUploadResult;
import io.quarkiverse.http.tus.client.runtime.TusClientProducer;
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
