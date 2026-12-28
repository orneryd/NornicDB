package txphase

import "context"

// AdministrationKey is the context key under which a running statement offers
// itself to the owners of administrative state (AdministrationObserver).
type AdministrationKey struct{}

// AdministrationObserver learns of accepted changes to databases, aliases,
// users, roles, rights and the pause of automatic embedding.
type AdministrationObserver interface{ ObserveAdministration() }

// Administered tells the statement ctx belongs to, if any, that an owner of
// administrative state has accepted a change. The owner calls it when the change
// is accepted, not when it is asked for, so a command that found nothing to do is
// not reported.
func Administered(ctx context.Context) {
	if observer, ok := ctx.Value(AdministrationKey{}).(AdministrationObserver); ok {
		observer.ObserveAdministration()
	}
}
