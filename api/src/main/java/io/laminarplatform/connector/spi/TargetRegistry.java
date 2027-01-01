package io.laminarplatform.connector.spi;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.commons.lang3.StringUtils;

import java.util.function.Supplier;

/**
 * Lookups are scoped to the tenant the host supplies (none by default). Another tenant's target looks the
 * same as a missing one, so callers can't learn which ids exist. A blank current tenant means an
 * internal caller, such as a connector on a dispatch thread, and sees every target.
 */
public class TargetRegistry {

    private final ConcurrentMap<String, Target> targets = new ConcurrentHashMap<>();
    private final java.util.Set<String> shared = ConcurrentHashMap.newKeySet();
    private final Supplier<String> currentTenantId;

    public TargetRegistry() {
        this(() -> StringUtils.EMPTY);
    }

    public TargetRegistry(Supplier<String> currentTenantId) {
        this.currentTenantId = currentTenantId;
    }

    public Target register(Target target) {
        targets.put(target.getTargetId(), target);
        return target;
    }

    /**
     * A target with no tenant that every tenant may migrate through (the sandbox's databases). It
     * stays out of every tenant's list and lookups, like any target the tenant doesn't own.
     */
    public Target registerShared(Target target) {
        shared.add(target.getTargetId());
        return register(target);
    }

    protected void remove(String targetId) {
        targets.remove(targetId);
    }

    public Optional<Target> find(String targetId) {
        return Optional.ofNullable(targets.get(targetId)).filter(t -> isOwnedBy(t, currentTenantId.get()));
    }

    public Target require(String targetId) {
        return find(targetId).orElseThrow(() -> notFound(targetId));
    }

    public List<Target> list() {
        String tenantId = currentTenantId.get();
        return targets.values().stream().filter(t -> isOwnedBy(t, tenantId)).toList();
    }

    /**
     * Throws if {@code targetId} names a target that {@code tenantId} doesn't own. An id that names
     * no target passes, because migrate requests also accept plain region strings here.
     */
    public void rejectIfOwnedByAnotherTenant(String targetId, String tenantId) {
        if (StringUtils.isBlank(targetId)) {
            return;
        }
        Target target = targets.get(targetId);
        if (target != null && !shared.contains(targetId) && !isOwnedBy(target, tenantId)) {
            throw notFound(targetId);
        }
    }

    private static boolean isOwnedBy(Target target, String tenantId) {
        return StringUtils.isBlank(tenantId) || tenantId.equals(target.getTenantId());
    }

    private static TargetNotFoundException notFound(String targetId) {
        return new TargetNotFoundException("No target found with id " + targetId);
    }
}
