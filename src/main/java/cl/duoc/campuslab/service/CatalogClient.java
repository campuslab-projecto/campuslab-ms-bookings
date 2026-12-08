
package cl.duoc.campuslab.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;

import org.springframework.http.client.SimpleClientHttpRequestFactory;

@Component
public class CatalogClient {

    private final RestClient restClient;

    public CatalogClient(
            @Value("${catalog.service.url:http://localhost:8087}")
            String catalogUrl) {

        SimpleClientHttpRequestFactory factory =
                new SimpleClientHttpRequestFactory();

        factory.setConnectTimeout(Duration.ofSeconds(3));
        factory.setReadTimeout(Duration.ofSeconds(5));

        this.restClient = RestClient.builder()
                .baseUrl(catalogUrl)
                .requestFactory(factory)
                .build();
    }

    // Reservar stock al aprobar una reserva
    public void reservarStock(
            Long bookingId,
            String resourceId,
            Integer quantity) {

        validarBookingId(bookingId);

        if (quantity == null || quantity < 1) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "La cantidad debe ser mayor o igual a 1"
            );
        }

        Long catalogResourceId = convertirResourceId(resourceId);

        try {
            restClient.post()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/catalog/stock/reserve")
                            .queryParam("bookingId", bookingId)
                            .queryParam("resourceId", catalogResourceId)
                            .queryParam("quantity", quantity)
                            .build())
                    .retrieve()
                    .onStatus(
                            HttpStatusCode::is4xxClientError,
                            (request, response) -> {
                                throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Catalogo rechazo la reserva de stock"
                                );
                            }
                    )
                    .toBodilessEntity();

        } catch (ResponseStatusException ex) {
            throw ex;

        } catch (RestClientException ex) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "No fue posible contactar al microservicio Catalogo",
                    ex
            );
        }
    }

    // Liberar stock al devolver o cancelar
    public void liberarStock(
            Long bookingId,
            String resourceId) {

        validarBookingId(bookingId);

        Long catalogResourceId = convertirResourceId(resourceId);

        try {
            restClient.post()
                    .uri(uriBuilder -> uriBuilder
                            .path("/api/catalog/stock/release")
                            .queryParam("bookingId", bookingId)
                            .queryParam("resourceId", catalogResourceId)
                            .build())
                    .retrieve()
                    .onStatus(
                            HttpStatusCode::is4xxClientError,
                            (request, response) -> {
                                throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Catalogo rechazo la liberacion de stock"
                                );
                            }
                    )
                    .toBodilessEntity();

        } catch (ResponseStatusException ex) {
            throw ex;

        } catch (RestClientException ex) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "No fue posible contactar al microservicio Catalogo",
                    ex
            );
        }
    }

    private void validarBookingId(Long bookingId) {

        if (bookingId == null || bookingId <= 0) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "El ID de reserva debe ser positivo"
            );
        }
    }

    private Long convertirResourceId(String resourceId) {

        if (resourceId == null || resourceId.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "El ID del recurso es obligatorio"
            );
        }

        try {
            Long id = Long.valueOf(resourceId.trim());

            if (id <= 0) {
                throw new NumberFormatException();
            }

            return id;

        } catch (NumberFormatException ex) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "El resourceId debe ser un ID numerico positivo de Catalogo"
            );
        }
    }
}
