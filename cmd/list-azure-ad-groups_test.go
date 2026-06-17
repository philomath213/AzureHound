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
	"encoding/json"
	"testing"

	"github.com/bloodhoundad/azurehound/v2/client"
	"github.com/bloodhoundad/azurehound/v2/client/mocks"
	"github.com/bloodhoundad/azurehound/v2/enums"
	"github.com/bloodhoundad/azurehound/v2/models/azure"
	"go.uber.org/mock/gomock"
)

func init() {
	setupLogger()
}

// TestListAllADGroups verifies the whole point of the az-ad-groups command:
// the groups endpoint is enumerated exactly ONCE, and that single stream is
// fanned out (via pipeline.Tee) to the passthrough, owners, and members
// collectors. With two groups on the wire we expect six muxed records:
// two AZGroup, two AZGroupOwner, two AZGroupMember.
func TestListAllADGroups(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := context.Background()

	mockClient := mocks.NewMockAzureClient(ctrl)

	mockGroupsChannel := make(chan client.AzureResult[azure.Group])
	mockOwnersChannel1 := make(chan client.AzureResult[json.RawMessage])
	mockOwnersChannel2 := make(chan client.AzureResult[json.RawMessage])
	mockMembersChannel1 := make(chan client.AzureResult[json.RawMessage])
	mockMembersChannel2 := make(chan client.AzureResult[json.RawMessage])

	mockTenant := azure.Tenant{}
	mockClient.EXPECT().TenantInfo().Return(mockTenant).AnyTimes()

	// KEY ASSERTION: groups are enumerated exactly once even though three
	// consumers (passthrough, owners, members) all use the stream. gomock's
	// ctrl.Finish() fails the test if this is called zero or more than once.
	mockClient.EXPECT().ListAzureADGroups(gomock.Any(), gomock.Any()).Return(mockGroupsChannel).Times(1)

	// One owners call and one members call per group (two groups -> two each).
	// Each expectation returns a distinct channel so the calls don't share a
	// single (already-drained) channel.
	mockClient.EXPECT().ListAzureADGroupOwners(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockOwnersChannel1).Times(1)
	mockClient.EXPECT().ListAzureADGroupOwners(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockOwnersChannel2).Times(1)
	mockClient.EXPECT().ListAzureADGroupMembers(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockMembersChannel1).Times(1)
	mockClient.EXPECT().ListAzureADGroupMembers(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockMembersChannel2).Times(1)

	// Emit two groups then close. No error result is sent, since an error
	// short-circuits group enumeration in listGroups.
	go func() {
		defer close(mockGroupsChannel)
		mockGroupsChannel <- client.AzureResult[azure.Group]{Ok: azure.Group{}}
		mockGroupsChannel <- client.AzureResult[azure.Group]{Ok: azure.Group{}}
	}()

	// Feed each per-group owners/members channel a single record then close.
	for _, ch := range []chan client.AzureResult[json.RawMessage]{
		mockOwnersChannel1, mockOwnersChannel2, mockMembersChannel1, mockMembersChannel2,
	} {
		ch := ch
		go func() {
			defer close(ch)
			ch <- client.AzureResult[json.RawMessage]{Ok: json.RawMessage{}}
		}()
	}

	channel := listAllADGroups(ctx, mockClient)

	counts := map[enums.Kind]int{}
	total := 0
	for result := range channel {
		wrapper, ok := result.(AzureWrapper)
		if !ok {
			t.Fatalf("failed type assertion: got %T, want %T", result, AzureWrapper{})
		}
		counts[wrapper.Kind]++
		total++
	}

	if total != 6 {
		t.Errorf("expected 6 muxed records (2 groups x {group, owners, members}), got %d", total)
	}
	for _, kind := range []enums.Kind{enums.KindAZGroup, enums.KindAZGroupOwner, enums.KindAZGroupMember} {
		if counts[kind] != 2 {
			t.Errorf("expected 2 records of kind %s, got %d", kind, counts[kind])
		}
	}
}
