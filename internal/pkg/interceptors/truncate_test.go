// Copyright 2023 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package interceptors

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	lpb "github.com/bazelbuild/reclient/api/log"
	ppb "github.com/bazelbuild/reclient/api/proxy"

	cpb "github.com/bazelbuild/remote-apis-sdks/go/api/command"
)

// testing whether truncate interceptor behaves as
// a passthrough for unexpected response and error types
func TestTruncateInterceptorHandleUnexpectedResponseTypes(t *testing.T) {
	tests := []struct {
		resp interface{}
		err  error
	}{
		{resp: nil, err: errors.New("want-error")},
		{resp: 23, err: nil},
		{resp: "foo", err: errors.New("bar")},
		{resp: nil, err: nil},
		{resp: &ppb.RunResponse{ExecutionId: "abc"}, err: nil},
	}

	interceptor := newTruncInterceptor(102, os.TempDir(), false)

	for _, tc := range tests {
		gotResp, gotErr := interceptor(context.Background(), tc.resp, nil, passThroughHandler(tc.err))
		if gotResp != tc.resp || gotErr != tc.err {
			t.Errorf("Invalid outputs, wanted: (resp: %+v, err: %+v), got: (resp: %+v, err: %+v)",
				tc.resp, tc.err, gotResp, gotErr)
		}
	}
}

// testing whether truncate interceptor truncate response as expected
// with various combinations of field lengths
func TestTruncateInterceptorTruncateResponses(t *testing.T) {
	maxSize := 5 * 1024

	tests := []struct {
		lengths       []int // lengths of Stderr, Stdout, and Result.Msg in RunResponse before the truncate operation
		wantedLengths []int // expected lengths of Stderr, Stdout, and Result.Msg in RunResponse after the truncate operation
	}{
		// lengths are in a following order: (1) Stderr, (2) Stdout, (3) Result.Msg
		{lengths: []int{2000, 3000, 7000}, wantedLengths: []int{2000, 2044, 1024}}, // Stderr should be truncated to min size, then Stdout
		{lengths: []int{4000, 2000, 10}, wantedLengths: []int{4000, 1059, 10}},     // ..but if Stderr is to short, it should be left untouched
		{lengths: []int{6000, 100, 100}, wantedLengths: []int{4870, 100, 100}},     // truncate only Result.Msg
		{lengths: []int{2000, 2000, 5000}, wantedLengths: []int{2000, 2000, 1068}}, // truncate only Stderr
		{lengths: []int{6000, 6000, 6000}, wantedLengths: []int{3020, 1024, 1024}}, // all fields over limit
		{lengths: []int{1500, 1500, 2000}, wantedLengths: []int{1500, 1500, 2000}}, // response smaller than max size (no truncation needed)
		{lengths: []int{0, 6000, 0}, wantedLengths: []int{0, 5075, 0}},             // don't truncate Result.Msg if it's below the limit
	}

	interceptor := newTruncInterceptor(maxSize, os.TempDir(), false)
	for _, tc := range tests {
		runResp := createResponse(tc.lengths[0], tc.lengths[1], tc.lengths[2])
		_, err := interceptor(context.Background(), runResp, nil, passThroughHandler(nil))
		desc := fmt.Sprintf("len(RunResponse) = [Result.Msg: %d, Stdout: %d, Stderr: %d]", tc.lengths[0], tc.lengths[1], tc.lengths[2])
		if err != nil {
			t.Errorf("%s: got error %q", desc, err)
		}

		if proto.Size(runResp) > maxSize {
			t.Errorf("%s: Invalid response size, wanted <= %d, got: %d", desc, maxSize, proto.Size(runResp))
		}
		gotLengths := []int{len(runResp.Result.Msg), len(runResp.Stdout), len(runResp.Stderr)}
		if !reflect.DeepEqual(tc.wantedLengths, gotLengths) {
			t.Errorf("%s: Invalid field lengths, wanted: %v, got: %v", desc, tc.wantedLengths, gotLengths)
		}
	}
}

func TestRunCommandResponseLimits(t *testing.T) {
	const mib = 1 << 20
	tests := []struct {
		name             string
		legacy           bool
		maxListen        int // response truncation threshold; 0 means the 8 MiB default
		inputLen         int
		stdoutLen        int
		wantOmittedInput bool
		wantTruncated    bool
		wantCode         codes.Code
	}{
		{name: "small response", inputLen: 16, stdoutLen: 2048},
		{name: "input exceeds response limit", inputLen: 9 * mib, stdoutLen: 2048, wantOmittedInput: true},
		{name: "input exceeds send cap", inputLen: 33 * mib, stdoutLen: 2048, wantOmittedInput: true},
		{name: "stdout exceeds response limit", stdoutLen: 9 * mib, wantTruncated: true},
		{name: "stdout exceeds send cap", maxListen: 48 * mib, stdoutLen: 40 * mib, wantTruncated: true},
		{name: "legacy limit rejects large request", legacy: true, inputLen: 9 * mib, stdoutLen: 2048, wantCode: codes.ResourceExhausted},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dumpDir := t.TempDir()
			command := &cpb.Command{Args: []string{"compile"}}
			if tc.inputLen > 0 {
				command.Input = &cpb.InputSpec{VirtualInputs: []*cpb.VirtualInput{{
					Path: "input", Contents: createBytesSlice(tc.inputLen),
				}}}
			}
			wantFull := createResponse(64, tc.stdoutLen, 3072)
			wantFull.ActionLog = &lpb.LogRecord{
				Command:          command,
				Result:           wantFull.Result,
				CompletionStatus: lpb.CompletionStatus_STATUS_CACHE_HIT,
				RemoteMetadata:   &lpb.RemoteMetadata{CacheHit: true, ActionDigest: "action/42"},
			}

			maxListen := 8 * mib
			if tc.maxListen != 0 {
				maxListen = tc.maxListen
			}
			// Independent limits truncate at no more than rewrapper accepts.
			maxSize := min(maxListen, 32*mib)
			server := grpc.NewServer(NewReproxyServerOptions(64*mib, maxListen, dumpDir, tc.legacy)...)
			ppb.RegisterCommandsServer(server, echoActionLogServer{response: wantFull})
			listener := bufconn.Listen(64 * 1024)
			go server.Serve(listener)
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient("passthrough:///test-reproxy",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return listener.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32*mib)),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			got, err := ppb.NewCommandsClient(conn).RunCommand(ctx, &ppb.RunRequest{
				Command:          command,
				ExecutionOptions: &ppb.ProxyExecutionOptions{IncludeActionLog: true},
			})
			if tc.wantCode != codes.OK {
				if status.Code(err) != tc.wantCode {
					t.Fatalf("RunCommand error = %v, want code %v", err, tc.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("RunCommand: %v", err)
			}
			size := proto.Size(got)
			if size > maxSize {
				t.Errorf("response = %d bytes, want at most %d bytes", size, maxSize)
			}
			if tc.wantTruncated {
				if size < maxSize-mib {
					t.Errorf("response = %d bytes, want stdout to use the available space under %d bytes", size, maxSize)
				}
				for _, stream := range []struct {
					name string
					got  []byte
					full []byte
				}{
					{"stdout", got.Stdout, wantFull.Stdout},
					{"stderr", got.Stderr, wantFull.Stderr},
				} {
					marker, kept, ok := bytes.Cut(stream.got, []byte("]..."))
					if !ok || !bytes.HasPrefix(marker, []byte("[content truncated")) ||
						len(stream.got) >= len(stream.full) || len(kept) == 0 ||
						!bytes.HasSuffix(stream.full, kept) {
						t.Errorf("%s did not retain its suffix with a truncation marker: got %d of %d bytes", stream.name, len(stream.got), len(stream.full))
					}
				}
			} else if !bytes.Equal(got.Stdout, wantFull.Stdout) || !bytes.Equal(got.Stderr, wantFull.Stderr) {
				t.Errorf("stdout/stderr changed: got %d/%d bytes, want %d/%d", len(got.Stdout), len(got.Stderr), len(wantFull.Stdout), len(wantFull.Stderr))
			}
			if !proto.Equal(got.Result, wantFull.Result) || got.ExecutionId != wantFull.ExecutionId {
				t.Error("response result or execution ID changed")
			}
			wantInput := command.Input
			if tc.wantOmittedInput {
				wantInput = nil
			}
			if !proto.Equal(got.ActionLog.GetCommand().GetInput(), wantInput) {
				t.Errorf("unexpected action log input, omitted = %v, want %v", got.ActionLog.GetCommand().GetInput() == nil, tc.wantOmittedInput)
			}
			if got.ActionLog.GetCompletionStatus() != lpb.CompletionStatus_STATUS_CACHE_HIT ||
				!proto.Equal(got.ActionLog.GetResult(), wantFull.ActionLog.Result) ||
				!proto.Equal(got.ActionLog.GetRemoteMetadata(), wantFull.ActionLog.RemoteMetadata) ||
				!reflect.DeepEqual(got.ActionLog.GetCommand().GetArgs(), []string{"compile"}) {
				t.Error("action log did not preserve completion status, result, remote metadata, and command arguments")
			}

			path := filepath.Join(dumpDir, "execution-"+wantFull.ExecutionId+".dump")
			if !tc.wantOmittedInput && !tc.wantTruncated {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("no dump expected for a small response, stat error: %v", err)
				}
				return
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			dump := &ppb.RunResponse{}
			if err := prototext.Unmarshal(data, dump); err != nil {
				t.Fatalf("reading dumped response: %v", err)
			}
			if !proto.Equal(dump, wantFull) {
				t.Error("dump did not contain the full original response")
			}
		})
	}
}

type echoActionLogServer struct {
	ppb.UnimplementedCommandsServer
	response *ppb.RunResponse
}

func (s echoActionLogServer) RunCommand(_ context.Context, req *ppb.RunRequest) (*ppb.RunResponse, error) {
	resp := &ppb.RunResponse{
		Stdout:      s.response.Stdout,
		Stderr:      s.response.Stderr,
		Result:      s.response.Result,
		ExecutionId: s.response.ExecutionId,
	}
	if req.GetExecutionOptions().GetIncludeActionLog() {
		resp.ActionLog = &lpb.LogRecord{
			Command:          req.GetCommand(),
			Result:           s.response.ActionLog.Result,
			RemoteMetadata:   s.response.ActionLog.RemoteMetadata,
			CompletionStatus: s.response.ActionLog.CompletionStatus,
		}
	}
	return resp, nil
}

func TestTruncationDoesNotMutateLoggedAction(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			resp := createResponse(64, 2048, 3072)
			input := &cpb.InputSpec{VirtualInputs: []*cpb.VirtualInput{{Path: "input", Contents: createBytesSlice(9 * 1024)}}}
			record := &lpb.LogRecord{Command: &cpb.Command{Input: input}}
			resp.ActionLog = record
			interceptor := newTruncInterceptor(8*1024, t.TempDir(), !legacy)
			if _, err := interceptor(context.Background(), resp, nil, passThroughHandler(nil)); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(record.GetCommand().GetInput(), input) {
				t.Error("response truncation removed input from the logger's record")
			}
			if legacy {
				if !proto.Equal(resp.ActionLog.GetCommand().GetInput(), input) {
					t.Error("legacy truncation removed echoed input")
				}
				if len(resp.Stdout) >= 2048 || len(resp.Stderr) >= 3072 {
					t.Error("legacy truncation did not shorten stdout and stderr")
				}
			} else if resp.ActionLog.GetCommand().GetInput() != nil {
				t.Error("oversized response still echoes input")
			}
		})
	}
}

func createResponse(msgLen, outLen, errLen int) *ppb.RunResponse {
	return &ppb.RunResponse{
		ExecutionId: "df989d09-a028-4286-964d-385ff2ca5c57",
		Result: &cpb.CommandResult{
			ExitCode: 0,
			Status:   1,
			Msg:      string(createBytesSlice(msgLen)),
		},
		Stdout: createBytesSlice(outLen),
		Stderr: createBytesSlice(errLen),
	}
}

func passThroughHandler(err error) grpc.UnaryHandler {
	return func(_ context.Context, req interface{}) (interface{}, error) {
		return req, err
	}
}

func createBytesSlice(length int) []byte {
	text := "foobar"
	resp := make([]byte, length)
	for i := 0; i < length; i++ {
		resp[i] = byte(text[i%len(text)])
	}
	return resp
}
