package com.innowise.payment_service.mapper;

import com.innowise.payment_service.dto.CreatePaymentRequest;
import com.innowise.payment_service.dto.PaymentResponse;
import com.innowise.payment_service.entity.Payment;
import org.mapstruct.BeanMapping;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.util.List;

@Mapper(componentModel = "spring")
public interface PaymentMapper {

    @BeanMapping(ignoreByDefault = true)
    @Mapping(target = "orderId", source = "orderId")
    Payment toEntity(CreatePaymentRequest request);

    PaymentResponse toResponse(Payment payment);

    List<PaymentResponse> toResponseList(List<Payment> payments);
}
