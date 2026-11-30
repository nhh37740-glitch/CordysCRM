package cn.cordys.common.idempotent;

import cn.cordys.common.exception.GenericException;
import cn.cordys.common.response.result.CrmHttpResultCode;
import cn.cordys.context.OrganizationContext;
import cn.cordys.security.SessionUtils;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.commons.lang3.StringUtils;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.core.Ordered;
import org.springframework.core.ParameterNameDiscoverer;
import org.springframework.core.annotation.Order;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.StandardEvaluationContext;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;

/**
 * Enforces short-window idempotency on methods annotated with {@link Idempotent}.
 */
@Aspect
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class IdempotentAspect {

    public static final String HEADER_IDEMPOTENCY_KEY = "X-Idempotency-Key";
    private static final String KEY_PREFIX = "crm:idem:";

    private final IdempotentStore idempotentStore;
    private final ExpressionParser parser = new SpelExpressionParser();
    private final ParameterNameDiscoverer parameterNameDiscoverer = new DefaultParameterNameDiscoverer();

    public IdempotentAspect(IdempotentStore idempotentStore) {
        this.idempotentStore = idempotentStore;
    }

    @Around("@annotation(idempotent)")
    public Object around(ProceedingJoinPoint joinPoint, Idempotent idempotent) throws Throwable {
        String bizKey = resolveBusinessKey(joinPoint, idempotent);
        String orgId = safeOrgId();
        String userId = safeUserId();
        String fullKey = KEY_PREFIX + idempotent.prefix() + ":" + orgId + ":" + userId + ":" + bizKey;
        String token = UUID.randomUUID().toString();

        if (!idempotentStore.tryAcquire(fullKey, token, Duration.ofSeconds(Math.max(1L, idempotent.ttlSeconds())))) {
            throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED, idempotent.message());
        }

        try {
            return joinPoint.proceed();
        } catch (Throwable ex) {
            if (idempotent.releaseOnError()) {
                idempotentStore.release(fullKey, token);
            }
            throw ex;
        }
    }

    private String resolveBusinessKey(ProceedingJoinPoint joinPoint, Idempotent idempotent) {
        String headerKey = resolveHeaderKey();
        if (StringUtils.isNotBlank(headerKey)) {
            return "hdr:" + headerKey.trim();
        }

        MethodSignature signature = (MethodSignature) joinPoint.getSignature();
        Method method = signature.getMethod();
        Object[] args = joinPoint.getArgs();

        if (StringUtils.isNotBlank(idempotent.key())) {
            EvaluationContext context = buildEvaluationContext(method, args);
            Object evaluated = parser.parseExpression(idempotent.key()).getValue(context);
            if (evaluated != null && StringUtils.isNotBlank(evaluated.toString())) {
                return evaluated.toString();
            }
        }

        return method.getDeclaringClass().getSimpleName() + "#" + method.getName() + ":" + Arrays.deepHashCode(args);
    }

    private EvaluationContext buildEvaluationContext(Method method, Object[] args) {
        StandardEvaluationContext context = new StandardEvaluationContext();
        String[] paramNames = parameterNameDiscoverer.getParameterNames(method);
        if (paramNames != null) {
            for (int i = 0; i < Math.min(paramNames.length, args.length); i++) {
                context.setVariable(paramNames[i], args[i]);
            }
        }
        return context;
    }

    private String resolveHeaderKey() {
        RequestAttributes attributes = RequestContextHolder.getRequestAttributes();
        if (attributes instanceof ServletRequestAttributes servletAttributes) {
            HttpServletRequest request = servletAttributes.getRequest();
            return request.getHeader(HEADER_IDEMPOTENCY_KEY);
        }
        return null;
    }

    private String safeOrgId() {
        try {
            String orgId = OrganizationContext.getOrganizationId();
            return StringUtils.isNotBlank(orgId) ? orgId : "default";
        } catch (Exception ignored) {
            return "default";
        }
    }

    private String safeUserId() {
        try {
            String userId = SessionUtils.getUserId();
            return StringUtils.isNotBlank(userId) ? userId : "anon";
        } catch (Exception ignored) {
            return "anon";
        }
    }
}
