package backup

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/samber/lo"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/pbconv"
	"github.com/zilliztech/milvus-backup/internal/task"
)

const (
	_cipherEzIDKey = "cipher.ezID"
	_cipherKeyKey  = "cipher.key"

	_rpcChWarnMessage = "Failed to back up RPC channel position. This won't cause the backup to fail, " +
		"but may lead to inconsistency when reconnecting to CDC for incremental data replication."
)

var (
	_ task.Executor  = (*databaseTask)(nil)
	_ task.Executor  = (*rbacTask)(nil)
	_ task.Executor  = (*rpcChannelPOSTask)(nil)
	_ task.Describer = (*rpcChannelPOSTask)(nil)
)

type databaseTask struct {
	dbName string

	clients     task.SlotReader[*runtimeClients]
	metaBuilder *metaBuilder

	logger *zap.Logger
}

func newDatabaseTask(taskID, dbName string, clients task.SlotReader[*runtimeClients], builder *metaBuilder) *databaseTask {
	return &databaseTask{
		dbName:      dbName,
		clients:     clients,
		metaBuilder: builder,
		logger:      log.With(zap.String("task_id", taskID), zap.String("db_name", dbName)),
	}
}

func (dt *databaseTask) cipherEnabled(properties []*backuppb.KeyValuePair) bool {
	var hasEzID, hasKey bool
	for _, prop := range properties {
		if prop.GetKey() == _cipherEzIDKey && prop.GetValue() != "" {
			hasEzID = true
		}
		if prop.GetKey() == _cipherKeyKey && prop.GetValue() != "" {
			hasKey = true
		}
	}

	return hasEzID && hasKey
}

func (dt *databaseTask) Execute(ctx context.Context) error {
	c, err := dt.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}

	var properties []*backuppb.KeyValuePair
	var dbID int64
	// if milvus does not support database, skip describe database
	if c.grpc.HasFeature(milvus.DescribeDatabase) {
		resp, err := c.grpc.DescribeDatabase(ctx, dt.dbName)
		if err != nil {
			return fmt.Errorf("backup: describe database %s: %w", dt.dbName, err)
		}
		properties = pbconv.MilvusKVToBakKV(resp.GetProperties())
		dbID = resp.GetDbID()
	}

	bakDB := &backuppb.DatabaseBackupInfo{DbName: dt.dbName, DbId: dbID, Properties: properties}

	if dt.cipherEnabled(properties) {
		dt.logger.Info("backup ezk")
		ezk, err := c.manage.GetEZK(ctx, dt.dbName)
		if err != nil {
			return fmt.Errorf("backup: get ezk: %w", err)
		}
		dt.logger.Info("get ezk done", zap.Int("length", len(ezk)))
		bakDB.Ezk = ezk
	}

	dt.metaBuilder.addDatabase(bakDB)

	return nil
}

type rbacTask struct {
	clients     task.SlotReader[*runtimeClients]
	metaBuilder *metaBuilder

	logger *zap.Logger
}

func newRBACTask(taskID string, clients task.SlotReader[*runtimeClients], metaBuilder *metaBuilder) *rbacTask {
	return &rbacTask{
		clients:     clients,
		metaBuilder: metaBuilder,
		logger:      log.With(zap.String("task_id", taskID)),
	}
}

func (rt *rbacTask) Execute(ctx context.Context) error {
	c, err := rt.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}

	rt.logger.Info("start backup RBAC")

	resp, err := c.grpc.BackupRBAC(ctx)
	if err != nil {
		return fmt.Errorf("backup: get RBAC info: %w", err)
	}
	rt.logger.Info("read RBAC info from milvus done",
		zap.Int("user", len(resp.GetRBACMeta().GetUsers())),
		zap.Int("role", len(resp.GetRBACMeta().GetRoles())),
		zap.Int("grant", len(resp.GetRBACMeta().GetGrants())),
		zap.Int("privilege_group", len(resp.GetRBACMeta().GetPrivilegeGroups())))

	rbacPb := &backuppb.RBACMeta{
		Users:           rt.users(resp.GetRBACMeta().GetUsers()),
		Roles:           rt.roles(resp.GetRBACMeta().GetRoles()),
		Grants:          rt.grants(resp.GetRBACMeta().GetGrants()),
		PrivilegeGroups: rt.privilegeGroups(resp.GetRBACMeta().GetPrivilegeGroups()),
	}

	rt.metaBuilder.setRBACMeta(rbacPb)

	rt.logger.Info("backup RBAC done")
	return nil
}

func (rt *rbacTask) users(users []*milvuspb.UserInfo) []*backuppb.UserInfo {
	bakUsers := make([]*backuppb.UserInfo, 0, len(users))
	for _, user := range users {
		roles := lo.Map(user.GetRoles(), func(role *milvuspb.RoleEntity, index int) *backuppb.RoleEntity {
			return &backuppb.RoleEntity{Name: role.GetName()}
		})
		bakUser := &backuppb.UserInfo{
			User:     user.GetUser(),
			Password: user.GetPassword(),
			Roles:    roles,
		}
		bakUsers = append(bakUsers, bakUser)
	}

	return bakUsers
}

func (rt *rbacTask) roles(roles []*milvuspb.RoleEntity) []*backuppb.RoleEntity {
	return lo.Map(roles, func(role *milvuspb.RoleEntity, _ int) *backuppb.RoleEntity {
		return &backuppb.RoleEntity{Name: role.Name}
	})
}

func (rt *rbacTask) grants(grants []*milvuspb.GrantEntity) []*backuppb.GrantEntity {
	bakGrants := make([]*backuppb.GrantEntity, 0, len(grants))
	for _, roleGrant := range grants {
		grantBak := &backuppb.GrantEntity{
			Role: &backuppb.RoleEntity{
				Name: roleGrant.GetRole().GetName(),
			},
			Object: &backuppb.ObjectEntity{
				Name: roleGrant.GetObject().GetName(),
			},
			ObjectName: roleGrant.GetObjectName(),
			Grantor: &backuppb.GrantorEntity{
				User: &backuppb.UserEntity{
					Name: roleGrant.GetGrantor().GetUser().GetName(),
				},
				Privilege: &backuppb.PrivilegeEntity{
					Name: roleGrant.GetGrantor().GetPrivilege().GetName(),
				},
			},
			DbName: roleGrant.GetDbName(),
		}
		bakGrants = append(bakGrants, grantBak)
	}

	return bakGrants
}

func (rt *rbacTask) privilegeGroups(groups []*milvuspb.PrivilegeGroupInfo) []*backuppb.PrivilegeGroupInfo {
	bakGroups := make([]*backuppb.PrivilegeGroupInfo, 0, len(groups))
	for _, group := range groups {
		privileges := lo.Map(group.GetPrivileges(), func(privilege *milvuspb.PrivilegeEntity, _ int) *backuppb.PrivilegeEntity {
			return &backuppb.PrivilegeEntity{Name: privilege.GetName()}
		})
		bakGroup := &backuppb.PrivilegeGroupInfo{
			GroupName:  group.GetGroupName(),
			Privileges: privileges,
		}
		bakGroups = append(bakGroups, bakGroup)
	}

	return bakGroups
}

type rpcChannelPOSTask struct {
	rpcChannelName string

	clients     task.SlotReader[*runtimeClients]
	metaBuilder *metaBuilder

	logger *zap.Logger
}

func newRPCChannelPOSTask(taskID, rpcChannelName string, clients task.SlotReader[*runtimeClients], metaBuilder *metaBuilder) *rpcChannelPOSTask {
	return &rpcChannelPOSTask{
		rpcChannelName: rpcChannelName,
		clients:        clients,
		metaBuilder:    metaBuilder,
		logger:         log.With(zap.String("task_id", taskID)),
	}
}

func (rt *rpcChannelPOSTask) Describe() string {
	return fmt.Sprintf("channel=%s", rt.rpcChannelName)
}

func (rt *rpcChannelPOSTask) Execute(ctx context.Context) error {
	c, err := rt.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}

	rt.logger.Info("start backup rpc channel pos", zap.String("rpc_channel", rt.rpcChannelName))
	pos, err := c.grpc.ReplicateMessage(ctx, rt.rpcChannelName)
	if err != nil {
		rt.logger.Warn(_rpcChWarnMessage, zap.Error(err))
		return nil
	}

	rt.logger.Info("backup rpc channel pos done", zap.String("pos", pos))
	rt.metaBuilder.setRPCChannelInfo(&backuppb.RPCChannelInfo{Name: rt.rpcChannelName, Position: pos})
	return nil
}
