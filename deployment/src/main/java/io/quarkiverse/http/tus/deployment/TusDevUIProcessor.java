package io.quarkiverse.http.tus.deployment;

import io.quarkiverse.http.tus.dev.TusDevUIJsonRpcService;
import io.quarkiverse.http.tus.runtime.TusUploadResource;
import io.quarkiverse.http.tus.runtime.config.TusBuildTimeConfig;
import io.quarkus.deployment.IsLocalDevelopment;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.devjsonrpc.spi.JsonRPCProvidersBuildItem;
import io.quarkus.devui.spi.page.CardPageBuildItem;
import io.quarkus.devui.spi.page.Page;

class TusDevUIProcessor {

    @BuildStep(onlyIf = IsLocalDevelopment.class)
    CardPageBuildItem createDevUICard(TusBuildTimeConfig config) {
        CardPageBuildItem card = new CardPageBuildItem();
        card.addPage(Page.webComponentPageBuilder()
                .title("Uploads")
                .icon("font-awesome-solid:cloud-arrow-up")
                .componentLink("qwc-tus-uploads.js"));
        card.addBuildTimeData("tusPath", TusUploadResource.TUS_PATH);
        card.addBuildTimeData("sseEnabled", config.sseEnabled());
        card.addBuildTimeData("authEnabled", config.authEnabled());
        return card;
    }

    /**
     * Dev UI registers the provider class as an unremovable bean itself, so this is the only
     * registration {@code TusDevUIJsonRpcService} needs — and it exists in dev mode only.
     */
    @BuildStep(onlyIf = IsLocalDevelopment.class)
    JsonRPCProvidersBuildItem registerJsonRpc() {
        return new JsonRPCProvidersBuildItem(TusDevUIJsonRpcService.class);
    }
}
