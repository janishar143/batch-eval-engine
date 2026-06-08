package com.batch.eval.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ServerConfig(int port) {
    public ServerConfig {
        if (port <= 0) {
            port = 8080;
        }
    }
}
