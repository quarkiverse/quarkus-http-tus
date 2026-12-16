package io.quarkiverse.http.tus.client.deployment;

import io.quarkiverse.http.tus.client.runtime.TusClientProducer;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.ExtensionSslNativeSupportBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;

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

    /** The client can upload to an https URL, also in a native executable. */
    @BuildStep
    ExtensionSslNativeSupportBuildItem sslInNative() {
        return new ExtensionSslNativeSupportBuildItem(FEATURE);
    }
}
