package com.mine.safety.config;

import com.mine.safety.config.ZLMediaConfig;
import com.mine.safety.entity.Camera;
import com.mine.safety.service.CameraService;
import com.mine.safety.service.StreamMappingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

@Component
public class StreamMappingInitializer implements ApplicationRunner {

    private static final Logger logger = LoggerFactory.getLogger(StreamMappingInitializer.class);

    private final CameraService cameraService;
    private final StreamMappingService streamMappingService;
    private final ZLMediaConfig zlMediaConfig;
    private final ZLMediaApiClient zlMediaApiClient;
    private final ExecutorService registrationExecutor = Executors.newFixedThreadPool(10);

    public StreamMappingInitializer(CameraService cameraService,
                                     StreamMappingService streamMappingService,
                                     ZLMediaConfig zlMediaConfig,
                                     ZLMediaApiClient zlMediaApiClient) {
        this.cameraService = cameraService;
        this.streamMappingService = streamMappingService;
        this.zlMediaConfig = zlMediaConfig;
        this.zlMediaApiClient = zlMediaApiClient;
    }

    @Override
    public void run(ApplicationArguments args) {
        logger.info("Starting stream mapping initialization...");

        try {
            List<Camera> cameras = cameraService.list();
            List<Camera> camerasWithRtsp = cameras.stream()
                    .filter(camera -> camera.getRtspUrl() != null && !camera.getRtspUrl().isBlank())
                    .collect(Collectors.toList());

            logger.info("Found {} cameras with RTSP URLs, starting parallel registration...", camerasWithRtsp.size());

            // Parallel registration using CompletableFuture
            List<CompletableFuture<Void>> futures = camerasWithRtsp.stream()
                    .map(camera -> CompletableFuture.runAsync(() -> {
                        logger.info("Registering stream proxy for camera: {}", camera.getRtspUrl());
                        registerStreamProxy(camera);
                    }, registrationExecutor))
                    .collect(Collectors.toList());

            // Wait for all registrations to complete
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            logger.info("Stream mapping initialization completed. Registered {} cameras.", camerasWithRtsp.size());
            // Static 3+3 override: 3 helmet + 8 cart (persistent across restarts)
            String helmetFlv = String.format("%s:%d/%s/%s.live.flv",
                zlMediaApiClient.getConfig().getUrl(), zlMediaApiClient.getConfig().getPort(), zlMediaApiClient.getConfig().getApp(), "test_output");
            String cartFlv = String.format("%s:%d/%s/%s.live.flv",
                zlMediaApiClient.getConfig().getUrl(), zlMediaApiClient.getConfig().getPort(), zlMediaApiClient.getConfig().getApp(), "cart_output");

            java.util.Map<String, String> staticMappings = new java.util.LinkedHashMap<>();
            staticMappings.put("rtmp://localhost:1935/live/test_output", helmetFlv);
            staticMappings.put("rtsp://192.168.1.102:554/stream", helmetFlv);
            staticMappings.put("rtsp://192.168.1.103:554/stream", helmetFlv);
            staticMappings.put("rtsp://192.168.1.104:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.105:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.106:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.107:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.108:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.109:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.110:554/stream", cartFlv);
            staticMappings.put("rtsp://192.168.1.111:554/stream", cartFlv);
            staticMappings.forEach((k, v) -> {
                streamMappingService.putMapping(k, v);
                logger.info("Static mapping: {} -> {}", k, v);
            });
        } catch (Exception e) {
            logger.error("Failed to initialize stream mappings", e);
        } finally {
            registrationExecutor.shutdown();
        }
    }

    private void registerStreamProxy(Camera camera) {
        try {
            // DB-backed mapping: if proxy_url is set, use it directly
            if (camera.getProxyUrl() != null && !camera.getProxyUrl().isBlank()) {
                streamMappingService.putMapping(camera.getRtspUrl(), camera.getProxyUrl());
                logger.info("DB mapping: {} -> {}", camera.getRtspUrl(), camera.getProxyUrl());
                return;
            }
            String rtspUrl = camera.getRtspUrl();
            ZLMediaConfig cfg = zlMediaApiClient.getConfig();

            // Check if this is a local RTMP stream pushed directly to ZLMediaKit
            // Format: rtmp://localhost:1935/live/<stream_name>
            boolean isLocalRtmp = rtspUrl.startsWith("rtmp://localhost")
                               || rtspUrl.startsWith("rtmp://127.0.0.1");

            if (isLocalRtmp && rtspUrl.contains("/live/")) {
                // Extract stream name from RTMP URL and use direct FLV
                String streamName = rtspUrl.substring(rtspUrl.indexOf("/live/") + 6);
                int q = streamName.indexOf('?');
                if (q > 0) streamName = streamName.substring(0, q);

                String directFlvUrl = String.format(
                    "%s:%d/%s/%s.live.flv",
                    zlMediaApiClient.getConfig().getUrl(), zlMediaApiClient.getConfig().getPort(), zlMediaApiClient.getConfig().getApp(), streamName
                );

                streamMappingService.putMapping(rtspUrl, directFlvUrl);
                logger.info("Direct FLV mapping: {} -> {}", rtspUrl, directFlvUrl);
                return;
            }

            // For external RTSP sources, try creating a ZLM proxy
            String streamName = System.currentTimeMillis() + "_" + UUID.randomUUID().toString().substring(0, 8);
            String response = zlMediaApiClient.addStreamProxy(rtspUrl, streamName);
            logger.info("ZLM addStreamProxy response: {}", response);

            String httpFlvUrl = String.format(
                "%s:%d/%s/%s.live.mp4",
                zlMediaApiClient.getConfig().getUrl(), zlMediaApiClient.getConfig().getPort(), zlMediaApiClient.getConfig().getApp(), streamName
            );

            streamMappingService.putMapping(rtspUrl, httpFlvUrl);
            logger.info("Added proxy mapping: {} -> {}", rtspUrl, httpFlvUrl);

        } catch (Exception e) {
            logger.error("Failed to register stream proxy for camera: {}", camera.getRtspUrl(), e);
        }
    }
}
