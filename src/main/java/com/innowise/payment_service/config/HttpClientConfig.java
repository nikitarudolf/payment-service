package com.innowise.payment_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

@Configuration(proxyBeanMethods = false)
public class HttpClientConfig {

    @Bean
    public RestClient randomNumberRestClient(RestClient.Builder builder, @Value("${services.random-number-url}") String url) {
        return serviceClient(builder, url);
    }

    @Bean
    public RestClient orderRestClient(RestClient.Builder builder, @Value("${services.order-url}") String url) {
        return serviceClient(builder, url);
    }

    private RestClient serviceClient(RestClient.Builder builder, String url) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();

        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(httpClient);
        factory.setReadTimeout(Duration.ofSeconds(3));
        return builder.baseUrl(url).requestFactory(factory).build();
    }
}
