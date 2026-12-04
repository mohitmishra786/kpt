// Copyright 2022-2026 The kpt Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package status

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/kptdev/kpt/internal/docs/generated/livedocs"
	argsutil "github.com/kptdev/kpt/pkg/lib/util/args"
	"github.com/kptdev/kpt/pkg/live"
	kptstatus "github.com/kptdev/kpt/pkg/status"
	"github.com/spf13/cobra"
	"k8s.io/kubectl/pkg/cmd/util"
	"sigs.k8s.io/cli-utils/cmd/status"
	"sigs.k8s.io/cli-utils/pkg/apply/poller"
	"sigs.k8s.io/cli-utils/pkg/inventory"
	"sigs.k8s.io/cli-utils/pkg/kstatus/polling"
	pollevent "sigs.k8s.io/cli-utils/pkg/kstatus/polling/event"
	"sigs.k8s.io/cli-utils/pkg/object"
)

func NewRunner(ctx context.Context, factory util.Factory,
	invFactory inventory.ClientFactory, loader status.Loader) *status.Runner {
	r := status.GetRunner(ctx, factory, invFactory, loader)
	r.PollerFactoryFunc = pollerFactoryFunc
	r.Command.Use = "status [PKG_PATH | -]"
	r.Command.Short = livedocs.StatusShort
	r.Command.Long = livedocs.StatusShort + "\n" + livedocs.StatusLong
	r.Command.Example = livedocs.StatusExamples
	runE := r.Command.RunE
	r.Command.RunE = func(cmd *cobra.Command, args []string) error {
		return runWithTimeoutCheck(r, runE, cmd, args)
	}
	return r
}

// runWithTimeoutCheck runs the cli-utils status command and returns an error
// if polling stopped because --timeout expired. cli-utils stops polling by
// cancelling the same context both when the resources reach the --poll-until
// status and when the timeout expires, and returns nil in both cases.
func runWithTimeoutCheck(r *status.Runner, runE func(*cobra.Command, []string) error,
	cmd *cobra.Command, args []string) error {
	pollerFactory := r.PollerFactoryFunc
	defer func() { r.PollerFactoryFunc = pollerFactory }()
	ctxPoller := &ctxRecordingPoller{}
	r.PollerFactoryFunc = func(f util.Factory) (poller.Poller, error) {
		p, err := pollerFactory(f)
		if err != nil {
			return nil, err
		}
		ctxPoller.Poller = p
		return ctxPoller, nil
	}

	if err := runE(cmd, args); err != nil {
		return err
	}
	if ctxPoller.ctx == nil || !errors.Is(ctxPoller.ctx.Err(), context.DeadlineExceeded) {
		return nil
	}
	pollUntil, err := cmd.Flags().GetString("poll-until")
	if err != nil {
		return err
	}
	if pollUntil == status.Forever {
		return nil
	}
	timeout, err := cmd.Flags().GetDuration("timeout")
	if err != nil {
		return err
	}
	return fmt.Errorf("timed out after %s waiting for all resources to reach the %q status", timeout, pollUntil)
}

// ctxRecordingPoller records the context passed to Poll so that the caller
// can tell why polling stopped.
type ctxRecordingPoller struct {
	poller.Poller
	ctx context.Context
}

func (p *ctxRecordingPoller) Poll(ctx context.Context, identifiers object.ObjMetadataSet,
	options polling.PollOptions) <-chan pollevent.Event {
	p.ctx = ctx
	return p.Poller.Poll(ctx, identifiers, options)
}

func NewCommand(ctx context.Context, factory util.Factory,
	invFactory inventory.ClientFactory, loader status.Loader) *cobra.Command {
	return NewRunner(ctx, factory, invFactory, loader).Command
}

func pollerFactoryFunc(f util.Factory) (poller.Poller, error) {
	return kptstatus.NewStatusPoller(f)
}

type RGInventoryLoader struct {
	factory util.Factory
	ctx     context.Context
}

func NewRGInventoryLoader(ctx context.Context, factory util.Factory) *RGInventoryLoader {
	return &RGInventoryLoader{
		factory: factory,
		ctx:     ctx,
	}
}

func (rir *RGInventoryLoader) GetInvInfo(cmd *cobra.Command, args []string) (inventory.Info, error) {
	if len(args) == 0 {
		// default to the current working directory
		cwd, err := os.Getwd()
		if err != nil {
			return nil, err
		}
		args = append(args, cwd)
	}

	path := args[0]
	var err error
	if args[0] != "-" {
		path, err = argsutil.ResolveSymlink(rir.ctx, path)
		if err != nil {
			return nil, err
		}
	}

	_, inv, err := live.Load(rir.ctx, rir.factory, path, cmd.InOrStdin())
	if err != nil {
		return nil, err
	}

	invInfo, err := live.ToInventoryInfo(inv)
	if err != nil {
		return nil, err
	}

	invClient, err := inventory.NewClient(rir.factory, live.WrapInventoryObjWithContext(rir.ctx),
		live.InvToUnstructuredFunc, inventory.StatusPolicyNone, live.ResourceGroupGVK)
	if err != nil {
		return nil, err
	}
	if err := live.VerifyInventoryIDMatch(invClient, invInfo); err != nil {
		return nil, err
	}

	return invInfo, nil
}
