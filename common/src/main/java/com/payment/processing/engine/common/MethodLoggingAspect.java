package com.payment.processing.engine.common;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs the start and end of every method of the controllers, services and listeners. The
 * transaction id comes from the logging context. Private helpers and calls a class makes to
 * itself are not intercepted.
 */
@Aspect
class MethodLoggingAspect {

    // Chosen by package, not annotation: a pointcut naming a class that a service lacks is ignored entirely.
    @Around("within(com.payment.processing.engine..controller..*)"
            + " || within(com.payment.processing.engine..service..*)"
            + " || within(com.payment.processing.engine..messaging..*)")
    Object logStartAndEnd(ProceedingJoinPoint call) throws Throwable {
        Logger log = LoggerFactory.getLogger(call.getSignature().getDeclaringType());
        String method = call.getSignature().getDeclaringType().getSimpleName() + "." + call.getSignature().getName();
        long start = System.nanoTime();
        log.info("START {}", method);
        try {
            Object result = call.proceed();
            log.info("END {} in {} ms", method, (System.nanoTime() - start) / 1_000_000);
            return result;
        } catch (Throwable e) {
            log.warn("END {} in {} ms with {}: {}", method, (System.nanoTime() - start) / 1_000_000,
                    e.getClass().getSimpleName(), e.getMessage());
            throw e;
        }
    }
}
