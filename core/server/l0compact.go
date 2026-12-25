package server

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/labstack/echo/v5"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/task"
)

const (
	l0CompactExecuting = 1
	l0CompactSuccess   = 2
	l0CompactFailed    = 3
)

type (
	startL0CompactFunc        func(ctx context.Context, params *cfg.Config, mgr *task.Manager, req app.L0CompactRequest) error
	l0CompactOutputExistsFunc func(ctx context.Context, params *cfg.Config, outputName string) (bool, error)
)

type l0CompactRequest struct {
	BackupName string `json:"backup_name"`
	OutputName string `json:"output_name"`
	Path       string `json:"path"`
	BucketName string `json:"bucket_name"`
}

type l0CompactResponse struct {
	StateCode    int    `json:"state_code"`
	BackupName   string `json:"backup_name"`
	OutputName   string `json:"output_name"`
	ErrorMessage string `json:"error_message,omitempty"`
}

type hasL0Response struct {
	BackupName string `json:"backup_name"`
	HasL0      bool   `json:"has_l0"`
}

type l0APIResponse struct {
	RequestID string                `json:"requestId,omitempty"`
	Code      backuppb.ResponseCode `json:"code"`
	Msg       string                `json:"msg"`
	Data      any                   `json:"data,omitempty"`
}

func (r l0APIResponse) GetRequestId() string           { return r.RequestID }
func (r l0APIResponse) GetCode() backuppb.ResponseCode { return r.Code }
func (r l0APIResponse) GetMsg() string                 { return r.Msg }

func writeL0Response(c *echo.Context, code backuppb.ResponseCode, msg string, data any) error {
	return writeResponse(c, l0APIResponse{
		RequestID: c.Request().Header.Get("request_id"), Code: code, Msg: msg, Data: data,
	})
}

func l0CompactResponseFromSnapshot(req l0CompactRequest, snap task.NodeSnapshot) l0CompactResponse {
	resp := l0CompactResponse{
		BackupName: req.BackupName,
		OutputName: req.OutputName,
	}
	switch snap.State {
	case task.StateSucceeded:
		resp.StateCode = l0CompactSuccess
	case task.StateFailed, task.StateCanceled:
		resp.StateCode = l0CompactFailed
		if snap.Error != nil {
			resp.ErrorMessage = snap.Error.Error()
		}
	default:
		resp.StateCode = l0CompactExecuting
	}
	return resp
}

func writeL0SnapshotResponse(c *echo.Context, req l0CompactRequest, snap task.NodeSnapshot) error {
	if snap.Labels[app.L0CompactSourceLabel] != req.BackupName {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, "output belongs to a different source backup", nil)
	}
	return writeL0Response(c, backuppb.ResponseCode_Success, "success", l0CompactResponseFromSnapshot(req, snap))
}

func forkL0CompactParams(base *cfg.Config, bucketName, backupPath string) (*cfg.Config, error) {
	overrides := map[string]string{"backup.storage.rootPath": backupPath}
	if bucketName != "" {
		overrides["backup.storage.bucketName"] = bucketName
	}
	return base.Fork(overrides)
}

func (s *Server) handleHasL0(c *echo.Context) error {
	backupName := c.QueryParam("backup_name")
	backupPath := c.QueryParam("path")
	if backupName == "" || backupPath == "" {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, "backup_name and path are required", nil)
	}
	params, err := forkL0CompactParams(s.params, c.QueryParam("bucket_name"), backupPath)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}
	has, err := app.HasL0(c.Request().Context(), params, backupName)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Fail, err.Error(), nil)
	}
	return writeL0Response(c, backuppb.ResponseCode_Success, "success",
		hasL0Response{BackupName: backupName, HasL0: has})
}

func (s *Server) handleL0Compact(c *echo.Context) error {
	var req l0CompactRequest
	if err := json.NewDecoder(c.Request().Body).Decode(&req); err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}
	if err := validateL0CompactRequest(req); err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}

	taskID := l0CompactTaskID(req.BucketName, req.Path, req.OutputName)
	if snap, err := s.config.taskMgr.Snapshot(taskID); err == nil {
		return writeL0SnapshotResponse(c, req, snap)
	}

	params, err := forkL0CompactParams(s.params, req.BucketName, req.Path)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}
	exists, err := s.config.l0CompactOutputExists(c.Request().Context(), params, req.OutputName)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Fail, err.Error(), nil)
	}
	if exists {
		return writeL0Response(c, backuppb.ResponseCode_Success, "success", l0CompactResponse{
			StateCode: l0CompactSuccess, BackupName: req.BackupName, OutputName: req.OutputName,
		})
	}

	if err := s.config.startL0Compact(c.Request().Context(), params, s.config.taskMgr, app.L0CompactRequest{
		TaskID:     taskID,
		BackupName: req.BackupName,
		OutputName: req.OutputName,
		Force:      true,
	}); err != nil {
		if errors.Is(err, task.ErrConflict) {
			if snap, snapErr := s.config.taskMgr.Snapshot(taskID); snapErr == nil {
				return writeL0SnapshotResponse(c, req, snap)
			}
		}
		log.Error("l0compact start fail",
			zap.String("source", req.BackupName),
			zap.String("output", req.OutputName),
			zap.Error(err))
		return writeL0Response(c, backuppb.ResponseCode_Fail, err.Error(), nil)
	}

	snap, err := s.config.taskMgr.Snapshot(taskID)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Fail, err.Error(), nil)
	}
	return writeL0Response(c, backuppb.ResponseCode_Success, "success", l0CompactResponseFromSnapshot(req, snap))
}

func (s *Server) handleGetL0Compact(c *echo.Context) error {
	req := l0CompactRequest{
		BackupName: c.QueryParam("backup_name"), OutputName: c.QueryParam("output_name"),
		Path: c.QueryParam("path"), BucketName: c.QueryParam("bucket_name"),
	}
	if err := validateL0CompactRequest(req); err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}

	taskID := l0CompactTaskID(req.BucketName, req.Path, req.OutputName)
	if snap, err := s.config.taskMgr.Snapshot(taskID); err == nil {
		return writeL0SnapshotResponse(c, req, snap)
	}

	params, err := forkL0CompactParams(s.params, req.BucketName, req.Path)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Parameter_Error, err.Error(), nil)
	}
	exists, err := s.config.l0CompactOutputExists(c.Request().Context(), params, req.OutputName)
	if err != nil {
		return writeL0Response(c, backuppb.ResponseCode_Fail, err.Error(), nil)
	}
	if !exists {
		return writeL0Response(c, backuppb.ResponseCode_Request_Object_Not_Found, "l0compact task and completed output not found", nil)
	}
	return writeL0Response(c, backuppb.ResponseCode_Success, "success", l0CompactResponse{
		StateCode: l0CompactSuccess, BackupName: req.BackupName, OutputName: req.OutputName,
	})
}

func validateL0CompactRequest(req l0CompactRequest) error {
	if req.BackupName == "" || req.OutputName == "" || req.Path == "" {
		return errors.New("backup_name, output_name and path are required")
	}
	if req.BackupName == req.OutputName {
		return errors.New("output_name must differ from backup_name")
	}
	return nil
}

func l0CompactTaskID(bucket, path, output string) string {
	return "l0compact:" + bucket + "\x00" + path + "\x00" + output
}
