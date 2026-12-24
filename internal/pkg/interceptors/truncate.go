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
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/bazelbuild/reclient/internal/pkg/ipc"
	"github.com/bazelbuild/reclient/internal/pkg/protoencoding"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	ppb "github.com/bazelbuild/reclient/api/proxy"

	log "github.com/golang/glog"
)

// DumpNameRegexPattern matches the names of full-response dumps.
const DumpNameRegexPattern = `^execution-\w{8}-\w{4}-\w{4}-\w{4}-\w{12}.dump$`

// NewReproxyServerOptions keeps request and response limits independent unless
// only the legacy limit is configured.
func NewReproxyServerOptions(maxRequestSize, maxResponseSize int, dumpDir string, legacyLimits bool) []grpc.ServerOption {
	if legacyLimits {
		maxRequestSize = maxResponseSize
	}
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxRequestSize),
		grpc.ChainUnaryInterceptor(UnaryServerInterceptor, newTruncInterceptor(maxResponseSize, dumpDir, !legacyLimits)),
		grpc.StreamInterceptor(StreamServerInterceptor),
	}
	if !legacyLimits {
		opts = append(opts, grpc.MaxSendMsgSize(ipc.GrpcMaxMsgSize))
	}
	return opts
}

func newTruncInterceptor(maxResponseSize int, dumpDir string, omitEchoedInput bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		h, err := handler(ctx, req)
		if err != nil {
			return h, err
		}
		resp, ok := h.(*ppb.RunResponse)
		if !ok {
			return h, err
		}
		truncateResponse(resp, maxResponseSize, dumpDir, omitEchoedInput)
		return resp, err
	}
}

func truncateResponse(response *ppb.RunResponse, maxResponseSize int, dumpDir string, omitEchoedInput bool) {
	responseSize := proto.Size(response)
	if responseSize <= maxResponseSize && (!omitEchoedInput || responseSize <= ipc.GrpcMaxMsgSize) {
		return
	}
	actionLog := response.GetActionLog()
	command := actionLog.GetCommand()
	omitInput := omitEchoedInput && command.GetInput() != nil
	if !omitInput && responseSize <= maxResponseSize {
		return
	}
	fileName, err := dumpResponse(response, dumpDir)
	if omitInput {
		// The logger retains the original record. Copy only the two containers
		// we change, not the input list or any of the other payloads.
		logCopy := shallowCopyWithout(actionLog, "command")
		logCopy.Command = shallowCopyWithout(command, "input")
		response.ActionLog = logCopy
		responseSize = proto.Size(response)
		if responseSize <= maxResponseSize {
			return
		}
	}

	var truncPrefix string
	if err != nil {
		truncPrefix = "[content truncated]..."
	} else {
		truncPrefix = fmt.Sprintf("[content truncated, full response in %s]...", fileName)
	}

	minFieldLen := 1024
	if minFieldLen < len(truncPrefix) {
		minFieldLen = len(truncPrefix)
	}

	if stderrLen := len(response.Stderr); stderrLen > minFieldLen {
		truncFieldLen := getTruncFieldLen(responseSize, stderrLen, maxResponseSize, minFieldLen, len(truncPrefix))
		response.Stderr = append([]byte(truncPrefix), response.Stderr[stderrLen-truncFieldLen:]...)
	}

	if responseSize = proto.Size(response); responseSize <= maxResponseSize {
		return
	}

	if stdoutLen := len(response.Stdout); stdoutLen > minFieldLen {
		truncFieldLen := getTruncFieldLen(responseSize, stdoutLen, maxResponseSize, minFieldLen, len(truncPrefix))
		response.Stdout = append([]byte(truncPrefix), response.Stdout[stdoutLen-truncFieldLen:]...)
	}

	if responseSize = proto.Size(response); responseSize <= maxResponseSize || response.Result == nil {
		return
	}
	if msgLen := len(response.Result.Msg); msgLen > minFieldLen {
		truncFieldLen := getTruncFieldLen(responseSize, msgLen, maxResponseSize, minFieldLen, len(truncPrefix))
		response.Result.Msg = truncPrefix + response.Result.Msg[msgLen-truncFieldLen:]
	}
}

func shallowCopyWithout[M proto.Message](src M, omitted protoreflect.Name) M {
	m := src.ProtoReflect()
	dst := m.New()
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Name() != omitted {
			dst.Set(fd, v)
		}
		return true
	})
	if unknown := m.GetUnknown(); len(unknown) != 0 {
		dst.SetUnknown(unknown)
	}
	return dst.Interface().(M)
}

func dumpResponse(response *ppb.RunResponse, dumpDir string) (string, error) {
	fileName := filepath.Join(dumpDir, fmt.Sprintf("execution-%s.dump", response.ExecutionId))
	text, err := formatResponseDump(response)
	if err != nil {
		log.Warningf("Failed to format response dump %q, err: %v", fileName, err)
		return "", err
	}
	file, err := os.Create(fileName)
	if err != nil {
		log.Warningf("Failed to create file %q, err: %v", fileName, err)
		return "", err
	}

	_, err = file.WriteString(text)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		log.Warningf("Failed to dump the response to %q, err: %v", fileName, err)
	}
	return fileName, err
}

func formatResponseDump(response *ppb.RunResponse) (text string, err error) {
	// Protobuf text formatting assumes that unknown fields have valid wire encoding.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("prototext panic: %v", p)
		}
	}()
	return protoencoding.TextWithIndent.Format(response), nil
}

func getTruncFieldLen(responseSize, currentFieldLen, maxResponseSize, minFieldLen, prefixLen int) int {
	truncFieldLen := maxResponseSize - (responseSize - currentFieldLen) - prefixLen
	if truncFieldLen >= (minFieldLen - prefixLen) {
		return truncFieldLen
	}
	return minFieldLen - prefixLen
}
