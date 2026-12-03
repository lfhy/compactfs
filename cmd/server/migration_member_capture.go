package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

// Local metadata keeps its originally selected member and leader cut. The
// operator supplies the original authenticated leader result separately; this
// consumer strictly checks its typed content and exact raw hash, without
// inferring that a historical unsigned capture proves fresh quorum now.
func readMemberStateCaptureRequest(ctx context.Context, metadataPath, imagePath, leaderPath, service string) (json.RawMessage, error) {
	return readMemberStateCaptureRequestProfile(ctx, metadataPath, imagePath, leaderPath, service, false)
}

func readMemberStateCaptureRequestProfile(ctx context.Context, metadataPath, imagePath, leaderPath, service string, transition bool) (json.RawMessage, error) {
	if ctx == nil {
		return nil, errors.New("member capture context required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metadataPath = conf.ExpandUser(metadataPath)
	if err := rejectServerPathSymlinks(metadataPath); err != nil {
		return nil, err
	}
	raw, err := readServerBoundedRegularFile(metadataPath, migrationFenceRequestMaxBytes, "member capture metadata must be a bounded regular non-symlink file")
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, errors.New("member capture metadata requires one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(raw); err != nil {
		return nil, err
	}
	var request authority.HashiCorpMemberStateCaptureRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return nil, fmt.Errorf("decode member capture metadata: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("member capture metadata must contain exactly one JSON object")
	}
	if request.Base.AuthorityService != service || len(request.Base.SourceImage) != 0 {
		return nil, errors.New("member capture metadata service differs or contains inline source image")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	leaderPath = conf.ExpandUser(leaderPath)
	if err := rejectServerPathSymlinks(leaderPath); err != nil {
		return nil, err
	}
	leaderRaw, err := readServerBoundedRegularFile(leaderPath, authority.MaxProductInitializationCaptureJSONBytes, "leader capture must be a bounded regular non-symlink file")
	if err != nil {
		return nil, err
	}
	var leader authority.ProductInitializationCapture
	if transition {
		joint, decodeErr := authority.DecodeProductInitializationTransitionCapture(leaderRaw)
		if decodeErr != nil {
			return nil, fmt.Errorf("validate original leader transition capture: %w", decodeErr)
		}
		leader = joint.Product.Capture
	} else {
		leader, err = authority.DecodeProductInitializationCapture(leaderRaw)
		if err != nil {
			return nil, fmt.Errorf("validate original leader capture: %w", err)
		}
	}
	hash := sha256.Sum256(leaderRaw)
	if request.LeaderEvidenceSHA256 != hex.EncodeToString(hash[:]) || request.LeaderNodeID != leader.Live.NodeID || request.LeaderTerm != leader.Live.Term || !reflect.DeepEqual(request.ExpectedApplication, leader.Durable.Native.Application) || request.Base.AuthorityService != leader.AuthorityService || request.Base.SourceImageSHA256 != leader.Durable.Native.SourceImageSHA256 || request.Base.RolloutMigrationID != leader.Binding.RolloutMigrationID || request.Base.TargetDigest != leader.Binding.TargetDigest || request.Base.ReceiptSHA256 != leader.Binding.ReceiptSHA256 || request.Base.ActivationHoldSHA256 != leader.Binding.ActivationHoldSHA256 {
		return nil, errors.New("member capture metadata differs from the original exact leader evidence")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	imagePath = conf.ExpandUser(imagePath)
	if err := rejectServerPathSymlinks(imagePath); err != nil {
		return nil, err
	}
	request.Base.SourceImage, err = readServerBoundedRegularFile(imagePath, authority.MaxProductInitializationSourceImageBytes, "member source image must be a bounded regular non-symlink file")
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	encoded, err := authority.MarshalHashiCorpMemberStateCaptureRequest(request)
	return json.RawMessage(encoded), err
}

func (c *migrationFenceCommand) runCaptureMember(ctx context.Context, rpc *cluster.RPCClient, request json.RawMessage, output io.Writer) error {
	var raw json.RawMessage
	method := authority.MethodMigrationCaptureMember
	if c.action == "capture-member-transition" {
		method = authority.MethodMigrationCaptureMemberInitTransition
	}
	if err := rpc.Call(ctx, method, request, &raw); err != nil {
		return err
	}
	var capture authority.HashiCorpMemberStateCapture
	var joint authority.HashiCorpMemberInitializationTransitionCapture
	var err error
	if c.action == "capture-member-transition" {
		joint, err = authority.DecodeHashiCorpMemberInitializationTransitionCapture(raw)
		capture = joint.Member
	} else {
		capture, err = authority.DecodeHashiCorpMemberStateCapture(raw)
	}
	if err != nil {
		return fmt.Errorf("validate local member capture response: %w", err)
	}
	expected, err := authority.DecodeHashiCorpMemberStateCaptureRequest(request)
	if err != nil {
		return err
	}
	if capture.AuthorityService != c.service || !capture.LocalOnly || capture.ExpectedNodeID != expected.ExpectedNodeID || capture.Identity.NodeID != expected.ExpectedNodeID || capture.LeaderEvidenceSHA256 != expected.LeaderEvidenceSHA256 || capture.LeaderNodeID != expected.LeaderNodeID || capture.LeaderTerm != expected.LeaderTerm || !reflect.DeepEqual(capture.ExpectedApplication, expected.ExpectedApplication) || capture.SourceImageSHA256 != expected.Base.SourceImageSHA256 || capture.Binding.RolloutMigrationID != expected.Base.RolloutMigrationID || capture.Binding.TargetDigest != expected.Base.TargetDigest || capture.Binding.ReceiptSHA256 != expected.Base.ReceiptSHA256 || capture.Binding.ActivationHoldSHA256 != expected.Base.ActivationHoldSHA256 {
		return errors.New("local member capture response differs from fixed request/source/leader/target")
	}
	var encoded []byte
	if c.action == "capture-member-transition" {
		encoded, err = json.Marshal(joint)
	} else {
		encoded, err = authority.MarshalHashiCorpMemberStateCapture(capture)
	}
	if err != nil {
		return err
	}
	if len(encoded) > authority.MaxProductInitializationCaptureJSONBytes {
		return errors.New("local member capture output exceeds byte bound")
	}
	if c.evidenceFile != "" {
		if err := writeProductInitializationCaptureEvidence(ctx, c.evidenceFile, encoded); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := output.Write(encoded)
	if err != nil {
		return err
	}
	if n != len(encoded) {
		return io.ErrShortWrite
	}
	return nil
}
