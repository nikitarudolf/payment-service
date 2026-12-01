package com.innowise.payment_service.client;

import com.innowise.payment_service.exception.PaymentDependencyException;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

@Component
@RequiredArgsConstructor
public class RandomNumberClient {

    private final RestClient randomNumberRestClient;

    public int getRandomNumber() {
        try {
            String body = randomNumberRestClient.get()
                    .uri(builder -> builder.path("/integers/")
                            .queryParam("num", 1)
                            .queryParam("min", 1)
                            .queryParam("max", 100)
                            .queryParam("col", 1)
                            .queryParam("base", 10)
                            .queryParam("format", "plain")
                            .queryParam("rnd", "new")
                            .build())
                    .accept(MediaType.TEXT_PLAIN)
                    .retrieve()
                    .body(String.class);
            int number = Integer.parseInt(body == null ? "" : body.strip());
            if (number < 1 || number > 100) {
                throw new NumberFormatException("Number outside the requested range");
            }
            return number;
        } catch (RestClientException ex) {
            throw new PaymentDependencyException(
                    "Random number service is unavailable. Retry with the same Idempotency-Key", ex);
        } catch (NumberFormatException ex) {
            throw new PaymentDependencyException(
                    "Random number service returned invalid data. Retry with the same Idempotency-Key", ex);
        }
    }
}
