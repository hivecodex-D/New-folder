// TranscriptionWebSocketHandler.java
package main.java.com.example.audio;

import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.*;
import org.springframework.web.reactive.socket.WebSocketMessage.Type;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.UUID;

@Component
public class TranscriptionWebSocketHandler implements WebSocketHandler {

    private final GeminiClientService geminiClientService;

    public TranscriptionWebSocketHandler(GeminiClientService geminiClientService) {
        this.geminiClientService = geminiClientService;
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        // Each websocket session gets its own sink to collect incoming binary audio
        // frames
        Sinks.Many<DataBuffer> audioSink = Sinks.many().unicast().onBackpressureBuffer(512, false);

        // Create a transcription flux from Gemini; geminiClientService will forward
        // audioSink.asFlux()
        Flux<String> transcripts = geminiClientService.streamTranscription(audioSink.asFlux(), session.getId())
                // protect client: map errors into textual errors and keep stream alive if
                // possible
                .onErrorContinue((err, obj) -> {
                    // log handled in service
                });

        // send transcripts to the client as text frames with JSON structure { type:
        // "transcript", text: "...", partial: true/false }
        Flux<WebSocketMessage> outbound = transcripts
                .map(text -> {
                    // simple JSON; use a proper serializer if you want
                    String json = "{\"type\":\"transcript\",\"text\":" + escapeJson(text) + "}";
                    return session.textMessage(json);
                });

        // Incoming: binary frames -> forward content to audioSink
        Mono<Void> inbound = session.receive()
                .flatMap(msg -> {
                    if (msg.getType() == Type.BINARY) {
                        // convert to DataBuffer and emit to sink
                        DataBuffer db = msg.getPayload();
                        // NOTE: Do NOT release here because we're passing DataBuffer downstream via
                        // sink;
                        // we will rely on DataBufferUtils.releaseLater or on gemini client to release.
                        Sinks.EmitResult res = audioSink.tryEmitNext(db);
                        if (res.isFailure()) {
                            // backpressure or closed sink; attempt drop or close connection
                            return session
                                    .send(Mono.just(session
                                            .textMessage("{\"type\":\"error\",\"message\":\"audio buffer overflow\"}")))
                                    .then(Mono.empty());
                        }
                        return Mono.empty();
                    } else if (msg.getType() == Type.TEXT) {
                        // handle control messages like "stop", "settings", etc.
                        // parse JSON control (omitted for brevity)
                        return Mono.empty();
                    }
                    return Mono.empty();
                }).then();

        // Combine inbound processing and outbound flux sending
        Mono<Void> outboundMono = session.send(outbound);

        // When the session terminates, complete the audio sink to tell Gemini the
        // stream ended
        return Mono.zip(inbound, outboundMono)
                .doFinally(sig -> {
                    try {
                        audioSink.tryEmitComplete();
                    } catch (Exception ex) {
                        // ignored
                    }
                })
                .then();
    }

    private static String escapeJson(String s) {
        if (s == null)
            return "\"\"";
        String escaped = s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
        return "\"" + escaped + "\"";
    }
}
