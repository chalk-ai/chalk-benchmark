package cmd

import (
	"fmt"

	"github.com/chalk-ai/chalk-go/gen/chalk/engine/v1/enginev1connect"
	"github.com/chalk-ai/ghz/runner"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// engineDescriptorOptions returns ghz options that supply the engine's method
// descriptors from the compiled Go protos, so ghz never needs gRPC server
// reflection, which Chalk engine listeners do not serve.
func engineDescriptorOptions() []runner.Option {
	b, err := queryServiceProtoset()
	if err != nil {
		panic(fmt.Sprintf("building chalk.engine.v1.QueryService protoset: %v", err))
	}
	return []runner.Option{runner.WithProtosetBinary(b)}
}

// queryServiceProtoset marshals a FileDescriptorSet holding the QueryService
// file and its transitive imports.
func queryServiceProtoset() ([]byte, error) {
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(enginev1connect.QueryServiceName)
	if err != nil {
		return nil, err
	}
	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	var add func(protoreflect.FileDescriptor)
	add = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		imports := fd.Imports()
		for i := 0; i < imports.Len(); i++ {
			add(imports.Get(i).FileDescriptor)
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(fd))
	}
	add(d.ParentFile())
	return proto.Marshal(set)
}
