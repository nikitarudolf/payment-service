package com.innowise.payment_service.security;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.io.Decoders;
import io.jsonwebtoken.security.Keys;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

@Service
public class JwtService {

    public static final String ROLE_CLAIM = "role";
    public static final String TYPE_CLAIM = "type";
    public static final String ACCESS_TOKEN_TYPE = "access";

    private final JwtParser parser;

    public JwtService(JwtProperties jwtProperties) {
        parser = StringUtils.hasText(jwtProperties.secret())
                ? Jwts.parser()
                        .verifyWith(Keys.hmacShaKeyFor(Decoders.BASE64.decode(jwtProperties.secret())))
                        .build()
                : null;
    }

    public Claims parseClaims(String token) {
        if (parser == null) {
            throw new JwtException("JWT verification is not configured");
        }
        return parser.parseSignedClaims(token).getPayload();
    }
}
