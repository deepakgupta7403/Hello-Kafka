package in.deepak.hellokafka.controller;

import in.deepak.hellokafka.dto.ApiResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/health")
@RequiredArgsConstructor
@Tag(name = "Health", description = "Kafka cluster reachability and smoke tests")
public class KafkaHealthController {

    private final KafkaAdmin kafkaAdmin;

    @Operation(summary = "Kafka reachability",
            description = "Lightweight Kafka reachability check — useful for smoke tests.")
    @GetMapping("/kafka")
    public ApiResponse<Map<String, Object>> kafka() {
        Map<String, Object> info = new HashMap<>();
        try (var client = org.apache.kafka.clients.admin.AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            var cluster = client.describeCluster();
            info.put("clusterId", cluster.clusterId().get());
            info.put("controller", cluster.controller().get().idString());
            info.put("nodes", cluster.nodes().get().stream().map(n -> n.host() + ":" + n.port()).toList());
            info.put("topics", client.listTopics().names().get());
            return ApiResponse.ok("kafka reachable", info);
        } catch (Exception e) {
            return ApiResponse.error("kafka unreachable: " + e.getMessage());
        }
    }
}
