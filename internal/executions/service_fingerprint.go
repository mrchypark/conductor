package executions

// ServiceBindingFingerprint pins the signed registration, not the unrelated
// entries refreshed in the same snapshot.
func ServiceBindingFingerprint(b ServiceBinding) string { return b.Digest() }
