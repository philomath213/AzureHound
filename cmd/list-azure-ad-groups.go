// Copyright (C) 2022 Specter Ops, Inc.
//
// This file is part of AzureHound.
//
// AzureHound is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// AzureHound is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package cmd

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/bloodhoundad/azurehound/v2/client"
	"github.com/bloodhoundad/azurehound/v2/panicrecovery"
	"github.com/bloodhoundad/azurehound/v2/pipeline"
	"github.com/spf13/cobra"
)

func init() {
	listRootCmd.AddCommand(listAzureADGroupsCmd)
	// Same --select flag (and default) as the standalone `group-members` command,
	// bound to the shared listGroupMembersSelect var declared in list-group-members.go.
	listAzureADGroupsCmd.Flags().StringSliceVar(&listGroupMembersSelect, "select", []string{"id,displayName,createdDateTime"}, `Select properties to include for group members. Use "" for Azure default properties.`)
}

var listAzureADGroupsCmd = &cobra.Command{
	Use:               "az-ad-groups",
	Long:              "Lists Azure AD Groups, their Owners and their Members (enumerates groups only once)",
	PersistentPreRunE: persistentPreRunE,
	Run:               listAzureADGroupsCmdImpl,
	SilenceUsage:      true,
}

func listAzureADGroupsCmdImpl(cmd *cobra.Command, args []string) {
	if len(args) > 0 {
		exit(fmt.Errorf("unsupported subcommand: %v", args))
	}

	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, os.Kill)
	defer gracefulShutdown(stop)

	log.V(1).Info("testing connections")
	azClient := connectAndCreateClient()
	log.Info("collecting azure ad groups, group owners and group members...")
	start := time.Now()
	stream := listAllADGroups(ctx, azClient)
	panicrecovery.HandleBubbledPanic(ctx, stop, log)
	outputStream(ctx, stream)
	duration := time.Since(start)
	log.Info("collection completed", "duration", duration.String())
}

// listAllADGroups enumerates groups a SINGLE time and fans that one stream out to
// the owners and members collectors via pipeline.Tee, instead of each standalone
// command re-running listGroups. This is the same pattern used by `list az-ad`,
// scoped to just the groups family.
func listAllADGroups(ctx context.Context, client client.AzureClient) <-chan interface{} {
	var (
		groups  = make(chan interface{}) // passthrough: emitted as-is
		groups2 = make(chan interface{}) // feeds group owners
		groups3 = make(chan interface{}) // feeds group members
	)

	// One enumeration of groups, tee'd to three consumers.
	pipeline.Tee(ctx.Done(), listGroups(ctx, client), groups, groups2, groups3)
	groupOwners := listGroupOwners(ctx, client, groups2)
	groupMembers := listGroupMembers(ctx, client, groups3)

	return pipeline.Mux(ctx.Done(),
		groups,
		groupOwners,
		groupMembers,
	)
}
