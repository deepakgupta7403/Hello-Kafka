package in.deepak.hellokafka.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI helloKafkaOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("HelloKafka API")
                        .description("Spring Boot + Apache Kafka — end-to-end best-practice showcase. "
                                + "Use these endpoints to publish events into the demo topics.")
                        .version("v1")
                        .contact(new Contact().name("Deepak").url("https://deepak.in"))
                        .license(new License().name("Apache 2.0").url("https://www.apache.org/licenses/LICENSE-2.0")))
                .servers(List.of(new Server().url("/").description("Default")));
    }
}
