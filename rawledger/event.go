// Package rawledger is the shared, adapter-neutral core that converts a
// Stellar LedgerCloseMeta, parsed or in canonical XDR form, into a RawLedger
// event.
//
// This package is the single piece reused by both runtime adapters:
//
//	rawledger                   <-- you are here (pure conversion)
//	    |
//	    +-- processors/raw-ledger-origin   (nebu CLI adapter)
//	    +-- source/cmd/raw-ledger-source   (flowctl service adapter)
//
// It deliberately knows nothing about Cobra, stdout, flowctl, gRPC,
// health endpoints, or backend selection. It depends only on the
// Stellar XDR types and the generated RawLedger message. Keep it that
// way: runtime concerns belong in the adapters.
package rawledger

import (
	"fmt"

	"github.com/stellar/go-stellar-sdk/xdr"

	pb "github.com/withObsrvr/stellar-raw-ledger-origin/gen/stellar/v1"
)

// ToRawLedger converts a single LedgerCloseMeta into a RawLedger event.
//
// It marshals the ledger to its canonical binary XDR form and records
// the sequence, network passphrase, and close time in Unix seconds.
// networkPassphrase may be empty; it is surfaced verbatim in the event's Network field so
// downstream consumers can tell mainnet ledgers from testnet ones.
//
// Marshal and close-time decoding failures are returned so the caller can
// decide whether to skip the ledger or abort.
func ToRawLedger(ledger xdr.LedgerCloseMeta, networkPassphrase string) (*pb.RawLedger, error) {
	xdrBytes, err := ledger.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("marshal ledger %d: %w", ledger.LedgerSequence(), err)
	}
	closeTimeMs, err := ledger.LedgerCloseTimeMs()
	if err != nil {
		return nil, fmt.Errorf("read ledger %d close time: %w", ledger.LedgerSequence(), err)
	}

	return &pb.RawLedger{
		Sequence:           ledger.LedgerSequence(),
		LedgerCloseMetaXdr: xdrBytes,
		Network:            networkPassphrase,
		ClosedAt:           closeTimeMs / 1000,
	}, nil
}

// FromXDR builds a RawLedger directly from canonical LedgerCloseMeta XDR.
// It reads only the sequence and close time through LedgerCloseMetaView and
// does not fully decode or re-marshal the ledger.
//
// The returned RawLedger borrows ledgerXDR. Callers must marshal or otherwise
// finish consuming the message before advancing a ledgerbackend.LedgerStream,
// whose yielded byte slice is valid only until the next iteration step.
func FromXDR(ledgerXDR []byte, networkPassphrase string) (*pb.RawLedger, error) {
	view := xdr.LedgerCloseMetaView(ledgerXDR)
	if err := view.ValidateFull(); err != nil {
		return nil, fmt.Errorf("validate ledger XDR: %w", err)
	}
	sequence, err := view.LedgerSequence()
	if err != nil {
		return nil, fmt.Errorf("read ledger sequence from XDR: %w", err)
	}
	closeTimeMs, err := view.LedgerCloseTimeMs()
	if err != nil {
		return nil, fmt.Errorf("read ledger %d close time in milliseconds from XDR: %w", sequence, err)
	}

	return &pb.RawLedger{
		Sequence:           sequence,
		LedgerCloseMetaXdr: ledgerXDR,
		Network:            networkPassphrase,
		ClosedAt:           closeTimeMs / 1000,
	}, nil
}
