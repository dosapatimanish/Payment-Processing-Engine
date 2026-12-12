package com.payment.processing.engine.payment.logging;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

/** Where the flow starts: gives each request a transaction id and logs its arrival and outcome. */
@Component
class RequestLoggingFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(RequestLoggingFilter.class);
    private static final String HEADER = "X-Transaction-Id";

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String uri = request.getRequestURI();
        return !(uri.startsWith("/payments") || uri.startsWith("/ui/"));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        // Always generated here, so a caller cannot reuse or forge one.
        String transactionId = TransactionIds.next();
        long start = System.nanoTime();
        try (var ignored = MDC.putCloseable("transactionId", transactionId)) {
            response.setHeader(HEADER, transactionId);
            log.info("HTTP {} {} started", request.getMethod(), request.getRequestURI());
            try {
                chain.doFilter(request, response);
            } finally {
                log.info("HTTP {} {} finished status={} in {} ms", request.getMethod(), request.getRequestURI(),
                        response.getStatus(), (System.nanoTime() - start) / 1_000_000);
            }
        }
    }
}
