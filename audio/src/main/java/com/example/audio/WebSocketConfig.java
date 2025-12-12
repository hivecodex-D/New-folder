// WebSocketConfig.java
package main.java.com.example.audio;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;
import org.springframework.web.reactive.socket.server.support.WebSocketHandlerAdapter;
import org.springframework.web.reactive.socket.WebSocketHandler;

import java.util.Map;

@Configuration
public class WebSocketConfig {

    private final TranscriptionWebSocketHandler transcriptionHandler;

    public WebSocketConfig(TranscriptionWebSocketHandler transcriptionHandler) {
        this.transcriptionHandler = transcriptionHandler;
    }

    @Bean
    public SimpleUrlHandlerMapping handlerMapping() {
        return new SimpleUrlHandlerMapping(Map.of("/ws/transcribe", (WebSocketHandler) transcriptionHandler), -1);
    }

    @Bean
    public WebSocketHandlerAdapter handlerAdapter() {
        return new WebSocketHandlerAdapter();
    }
}
