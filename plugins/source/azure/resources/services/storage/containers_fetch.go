package storage

import (
	"context"

	"github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/storage/armstorage"
	"github.com/cloudquery/cloudquery/plugins/source/azure/client"
	"github.com/cloudquery/plugin-sdk/v4/schema"
)

func fetchContainers(ctx context.Context, meta schema.ClientMeta, parent *schema.Resource, res chan<- any) error {
	cl := meta.(*client.Client)
	svc, err := armstorage.NewBlobContainersClient(cl.SubscriptionId, cl.Creds, cl.Options)
	if err != nil {
		return err
	}
	item := parent.Item.(*armstorage.Account)
	group, err := client.ParseResourceGroup(*item.ID)
	if err != nil {
		return err
	}
	maxContainers := cl.MaxStorageContainersPerAccount()
	pager := svc.NewListPager(group, *item.Name, nil)
	count := 0
	for pager.More() {
		p, err := pager.NextPage(ctx)
		if err != nil {
			return err
		}
		if maxContainers > 0 && count+len(p.Value) > maxContainers {
			remaining := maxContainers - count
			if remaining > 0 {
				res <- p.Value[:remaining]
			}
			cl.Logger().Warn().
				Str("account", *item.Name).
				Str("resource_group", group).
				Int("max_containers", maxContainers).
				Msg("storage container sync capped at configured maximum; remaining containers skipped")
			return nil
		}
		count += len(p.Value)
		res <- p.Value
	}
	return nil
}
