package com.batch.eval.support;

import com.batch.eval.config.EndpointConfig;
import com.batch.eval.config.EngineConfig;
import com.batch.eval.config.ScalingLimits;
import com.batch.eval.config.ServerConfig;

import java.nio.file.Path;

public final class TestEngineConfig {
    private TestEngineConfig() {}

    public static EngineConfig create(Path outputDir) {
        return create(outputDir, ScalingLimits.defaults());
    }

    public static EngineConfig create(Path outputDir, ScalingLimits scaling) {
        return new EngineConfig(
                outputDir.toString(),
                10,
                2,
                4,
                100.0,
                10,
                2,
                1,
                10,
                5,
                new EndpointConfig("http://localhost", "KEY", "meta-llama-3-8b-instruct", 16, 0.0),
                new ServerConfig(0),
                scaling
        );
    }
}
