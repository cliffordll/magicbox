/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package registry

import (
	"fmt"
	"strconv"
	"time"
)

func routeBindingFromFields(fields map[string]string) (RouteBinding, error) {
	created, err := requiredRouteTime(fields, "created_at")
	if err != nil {
		return RouteBinding{}, err
	}
	lastSeen, err := optionalRouteTime(fields, "last_seen_at", created)
	if err != nil {
		return RouteBinding{}, err
	}
	expiresAt, err := optionalRouteTime(fields, "expires_at", created)
	if err != nil {
		return RouteBinding{}, err
	}
	absoluteExpiresAt, err := optionalRouteTime(fields, "absolute_expires_at", expiresAt)
	if err != nil {
		return RouteBinding{}, err
	}
	epoch, err := optionalRouteInt64(fields, "binding_epoch", 1)
	if err != nil {
		return RouteBinding{}, err
	}
	state := normalizeRouteState(fields["state"])
	if fields["state"] == "Provisioning" {
		state = RouteState("Provisioning")
	}
	dormantField := "dormant_at"
	if fields[dormantField] == "" {
		dormantField = "dormant_requested_at"
	}
	dormantAt, err := optionalRouteTime(fields, dormantField, time.Time{})
	if err != nil {
		return RouteBinding{}, err
	}
	routeReactivatedAt, err := optionalRouteTime(fields, "route_reactivated_at", time.Time{})
	if err != nil {
		return RouteBinding{}, err
	}
	return RouteBinding{
		RouteID: fields["route_id"], AgentID: fields["agent_id"], RevisionID: fields["revision_id"],
		Version: fields["version"], RuntimeID: fields["runtime_id"], State: state, BindingEpoch: epoch,
		CreatedAt: created, LastSeenAt: lastSeen, DormantAt: dormantAt,
		RouteReactivatedAt: routeReactivatedAt,
		ExpiresAt:          expiresAt, AbsoluteExpiresAt: absoluteExpiresAt,
	}, nil
}

func requiredRouteTime(fields map[string]string, name string) (time.Time, error) {
	value, found := fields[name]
	if !found || value == "" {
		return time.Time{}, fmt.Errorf("decode route %s: missing value", name)
	}
	millis, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("decode route %s: %w", name, err)
	}
	return time.UnixMilli(millis), nil
}

func optionalRouteTime(fields map[string]string, name string, fallback time.Time) (time.Time, error) {
	value := fields[name]
	if value == "" {
		return fallback, nil
	}
	millis, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("decode route %s: %w", name, err)
	}
	return time.UnixMilli(millis), nil
}

func optionalRouteInt64(fields map[string]string, name string, fallback int64) (int64, error) {
	value := fields[name]
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("decode route %s: %w", name, err)
	}
	return parsed, nil
}
