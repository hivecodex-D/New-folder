// GeminiClientService.java
package main.java.com.example.audio;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;
import java.util.UUID;

@Service
public class GeminiClientService {

    private static final Logger log = LoggerFactory.getLogger(GeminiClientService.class);

    private final WebClient webClient;
    private final String geminiUrl;
    private final String apiKey;
    private final String contentType;

    public GeminiClientService(@Value("${app.gemini.url}") String geminiUrl,
            @Value("${app.gemini.apiKey}") String apiKey,
            @Value("${app.gemini.contentType:audio/pcm}") String contentType) {
        this.geminiUrl = geminiUrl;
        this.apiKey = apiKey;
        this.contentType = contentType;

        HttpClient httpClient = HttpClient.create()
                .compress(true)
                .keepAlive(true)
                .wiretap(false);

        this.webClient = WebClient.builder()
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .defaultHeader("Authorization", "Bearer " + apiKey)
                .build();
    }

    /**
     * Stream audio to Gemini and return a Flux of partial transcription strings.
     *
     * @param audioFlux Flux of DataBuffer audio chunks from a session
     * @param sessionId id used for logging/tracing
     * @return Flux<String> streaming partial transcripts (one string per partial
     *         event)
     */
    public Flux<String> streamTranscription(Flux<DataBuffer> audioFlux, String sessionId) {
        // Defensive: enforce reasonable backpressure/timeout on the ingest stream
        // (frontend should respect pacing).
        Flux<DataBuffer> safeAudioFlux = audioFlux
                .onBackpressureBuffer(1024, db -> {
                    // if overflow, release buffer to avoid memory leak
                    DataBufferUtils.release(db);
                    log.warn("[{}] audio buffer overflow, dropping chunk", sessionId);
                });

        // Build streaming request: POST with chunked body
        return webClient.post()
                .uri(geminiUrl)
                .contentType(MediaType.parseMediaType(contentType))
                .accept(MediaType.TEXT_EVENT_STREAM, MediaType.APPLICATION_NDJSON, MediaType.APPLICATION_JSON)
                .body(BodyInserters.fromDataBuffers(safeAudioFlux)) // send raw bytes
                .retrieve()
                .bodyToFlux(String.class) // assume newline-delimited JSON or text events
                .retryWhen(Retry.backoff(2, Duration.ofMillis(500)).filter(ex -> {
                    log.warn("[{}] retrying to send stream due to: {}", sessionId, ex.toString());
                    return true;
                }))
                .flatMap(line -> {
                    // Parse the line/jchunk received from Gemini. Most streaming APIs emit JSON
                    // objects or SSE data.
                    // For example: { "type":"partial", "text":"hel" }
                    // We'll simply return the raw string for now; replace with JSON parsing if
                    // needed.
                    String msg = line.trim();
                    if (msg.isEmpty())
                        return Mono.empty();
                    // If the provider sends json lines, you can map them to a POJO here.
                    return Mono.just(msg);
                })
                .doOnError(err -> log.error("[{}] error from gemini stream: {}", sessionId, err.toString()))
                .doFinally(sig -> log.info("[{}] gemini stream finished with signal: {}", sessionId, sig));
    }
}
