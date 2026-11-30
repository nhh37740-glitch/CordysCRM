package cn.cordys.common.idempotent;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a controller or service method as idempotent over a short deduplication window.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Idempotent {

    /**
     * Business key namespace prefix.
     */
    String prefix();

    /**
     * Optional SpEL expression evaluated against method parameters.
     */
    String key() default "";

    /**
     * Deduplication window in seconds.
     */
    long ttlSeconds() default 5;

    /**
     * Whether to release the idempotency token immediately when the invocation throws.
     */
    boolean releaseOnError() default true;

    /**
     * Error message returned when a duplicate request is rejected.
     */
    String message() default "Duplicate request, please do not submit repeatedly";
}
