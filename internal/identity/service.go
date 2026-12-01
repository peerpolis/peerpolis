package identity

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
)

// ControlBridge bridges internal/identity services to the Control Plane without circular imports.
type ControlBridge interface {
	PairingHostHooks
	RevocationCoordinator
	RecoveryPeerResolver
}

// ManagerConfig configures the Milestone 7 multi-device identity manager.
type ManagerConfig struct {
	Paths      config.Paths
	Passphrase []byte
	Bridge     ControlBridge
	Clock      func() time.Time
	Logger     *slog.Logger
}

// Manager unifies PairingService (/peerpolis/pairing/1.0.0), RevocationService,
// and RecoveryService (BIP-39 + Tier 1 Shamir /peerpolis/recovery/1.0.0).
type Manager struct {
	Pairing    *PairingService
	Revocation *RevocationService
	Recovery   *RecoveryService
}

// NewManager initializes all Milestone 7 identity subsystems and registers their libp2p stream handlers.
func NewManager(
	h host.Host,
	id *ppcrypto.Identity,
	repo *storage.Repository,
	cfg ManagerConfig,
) (*Manager, error) {
	if id == nil || repo == nil {
		return nil, errors.New("new identity manager: identity and repository are required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	pairing := NewPairingService(h, id, repo, cfg.Paths, cfg.Passphrase, cfg.Bridge, clock, logger)
	revocation := NewRevocationService(id, repo, cfg.Bridge, clock, logger)
	recovery := NewRecoveryService(h, id, repo, cfg.Paths, cfg.Passphrase, cfg.Bridge, clock, logger)

	return &Manager{
		Pairing:    pairing,
		Revocation: revocation,
		Recovery:   recovery,
	}, nil
}

// Close shuts down pairing and recovery stream handlers cleanly and zeroes all ephemeral key buffers.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	var errs []error
	if m.Pairing != nil {
		if err := m.Pairing.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if m.Recovery != nil {
		if err := m.Recovery.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// EnsureLocalDeviceRecorded ensures this node's active DeviceCertificate is persisted in SQLite devices.
func EnsureLocalDeviceRecorded(ctx context.Context, id *ppcrypto.Identity, repo *storage.Repository) error {
	if id == nil || repo == nil {
		return nil
	}
	cert := id.DeviceCertificate()
	certBytes, err := ppcrypto.MarshalDeterministic(cert)
	if err != nil {
		return err
	}
	return repo.UpsertDevice(ctx, storage.DeviceRecord{
		DeviceID:     id.DeviceID(),
		UserID:       id.UserID(),
		DeviceName:   cert.GetDeviceName(),
		NodePubKey:   id.NodePublicKey(),
		DevicePubKey: id.DevicePublicKey(),
		Status:       storage.DeviceStatusActive,
		IssuedAt:     cert.GetIssuedAt(),
		ExpiresAt:    cert.GetExpiresAt(),
		CertBytes:    certBytes,
	})
}
