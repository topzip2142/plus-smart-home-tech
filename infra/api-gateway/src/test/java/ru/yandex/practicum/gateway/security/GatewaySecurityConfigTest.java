package ru.yandex.practicum.gateway.security;

import lombok.AccessLevel;
import lombok.experimental.FieldDefaults;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.reactive.server.WebTestClientBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.springframework.web.reactive.function.server.RequestPredicates.path;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureWebTestClient
@FieldDefaults(level = AccessLevel.PRIVATE)
class GatewaySecurityConfigTest {

    @Autowired
    WebTestClient webTestClient;

    @Test
    void catalogGet_isPublic() {
        webTestClient.get().uri("/api/products")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderCreate_withoutCredentials_isUnauthorized() {
        webTestClient.post().uri("/api/orders")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void productWrite_withUserCredentials_isForbidden() {
        webTestClient.patch().uri("/api/products/1")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void productWrite_withAdminCredentials_passesSecurity() {
        webTestClient.patch().uri("/api/products/1")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void unknownRoute_withAdminCredentials_isForbidden() {
        webTestClient.get().uri("/api/unknown")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void corsPreflight_isPublic() {
        webTestClient.options().uri("/api/orders")
                .header(HttpHeaders.ORIGIN, "http://localhost:3000")
                .header("Access-Control-Request-Method", "POST")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void ordersByEmail_withUserCredentials_passesSecurity() {
        webTestClient.get().uri("/api/orders/by-email?email=ivan@example.com")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void ordersByEmail_withoutCredentials_isUnauthorized() {
        webTestClient.get().uri("/api/orders/by-email?email=ivan@example.com")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void orderCreate_withUserCredentials_passesSecurity() {
        webTestClient.post().uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void ordersList_withUserCredentials_isForbidden() {
        webTestClient.get().uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void ordersList_withAdminCredentials_passesSecurity() {
        webTestClient.get().uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void ordersList_withoutCredentials_isUnauthorized() {
        webTestClient.get().uri("/api/orders")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void ordersByEmail_withAdminCredentials_isForbidden() {
        webTestClient.get().uri("/api/orders/by-email?email=ivan@example.com")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void orderGetById_withUserCredentials_passesSecurity() {
        webTestClient.get().uri("/api/orders/42")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderGetById_withoutCredentials_isUnauthorized() {
        webTestClient.get().uri("/api/orders/42")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void categoriesGet_isPublic() {
        webTestClient.get().uri("/api/categories")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void inventoryGet_isPublic() {
        webTestClient.get().uri("/api/inventory")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void categoryWrite_withUserCredentials_isForbidden() {
        webTestClient.post().uri("/api/categories")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void inventoryWrite_withUserCredentials_isForbidden() {
        webTestClient.put().uri("/api/inventory/1")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void unknownRoute_anonymous_isForbidden() {
        webTestClient.get().uri("/api/unknown")
                .exchange()
                .expectStatus().isForbidden();
    }


    private String basic(String username, String password) {
        String value = username + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    @TestConfiguration
    static class TestBackendConfig {

        @Bean
        RouterFunction<ServerResponse> testBackendRoutes() {
            return route(path("/test-backend"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/products/**"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/orders/**"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/orders"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/categories/**"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/categories"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/inventory/**"), request -> ServerResponse.ok().build())
                    .andRoute(path("/api/inventory"), request -> ServerResponse.ok().build());
        }

        @Bean
        WebTestClientBuilderCustomizer webTestClientBuilderCustomizer() {
            return builder -> builder.baseUrl("http://localhost");
        }
    }
}