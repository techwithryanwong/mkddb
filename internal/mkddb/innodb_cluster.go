package mkddb

import (
	"fmt"
	"strings"
)

// innodbClusterMetadataRelation exposes the mysql_innodb_cluster_metadata
// virtual schema used by MySQL Shell / InnoDB Cluster tooling. When Group
// Replication is running, cluster/cluster-set/replicaset/instance rows are
// derived from the live multi-member group topology; otherwise the tables are
// present and empty.
func (db *DB) innodbClusterMetadataRelation(name, alias string) (*relation, bool, error) {
	makeRel := func(cols []relColumn, rows [][]any) *relation {
		rel := &relation{cols: cols, rows: rows}
		for i := range rel.cols {
			rel.cols[i].Table = alias
			rel.cols[i].OrgTable = alias
		}
		return rel
	}
	clusterID, clusterName, topology, primary, instances, ok := db.GroupClusterMetadata()
	clusterType := "Group Replication"
	rsID := clusterID + "-rs"
	desc := "mkddb Group Replication cluster"
	attrs := `{"mysql_version":"8.4.13"}`
	switch name {
	case "clusters":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("cluster_name", TypeVarchar, 255),
			vcol("description", TypeVarchar, 255), vcol("cluster_type", TypeVarchar, 32),
			vcol("router_user", TypeVarchar, 32), vcol("router_password", TypeVarchar, 255),
			vcol("router_rest_user", TypeVarchar, 32), vcol("router_rest_password", TypeVarchar, 255),
			vcolInt("router_http_port"), vcolInt("router_x_port"), vcolInt("router_mysql_port"),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, clusterName, desc, clusterType, nil, nil, nil, nil, int64(8443), int64(33060), int64(6446)})
		}
		return makeRel(cols, rows), true, nil
	case "clustersets":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("cluster_set_id", TypeVarchar, 36),
			vcol("cluster_set_name", TypeVarchar, 255), vcol("cluster_name", TypeVarchar, 255),
			vcol("cluster_type", TypeVarchar, 32),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, clusterID, clusterName + "_cs", clusterName, clusterType})
		}
		return makeRel(cols, rows), true, nil
	case "replicasets":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("replicaset_id", TypeVarchar, 36),
			vcol("replicaset_name", TypeVarchar, 255), vcol("cluster_type", TypeVarchar, 32),
			vcol("topology_mode", TypeVarchar, 32), vcol("primary_member_id", TypeVarchar, 36),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, rsID, "default", clusterType, topology, primary})
		}
		return makeRel(cols, rows), true, nil
	case "instances":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("replicaset_id", TypeVarchar, 36),
			vcol("instance_id", TypeVarchar, 36), vcol("mysql_server_uuid", TypeVarchar, 36),
			vcol("address", TypeVarchar, 255), vcol("mysql_version", TypeVarchar, 64),
		}
		var rows [][]any
		for _, inst := range instances {
			rows = append(rows, []any{inst.ClusterID, inst.ReplicaSet, inst.InstanceID, inst.UUID, inst.Address, inst.Version})
		}
		return makeRel(cols, rows), true, nil
	case "routers":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("router_id", TypeVarchar, 36),
			vcol("address", TypeVarchar, 255), vcol("router_name", TypeVarchar, 255),
		}
		return makeRel(cols, [][]any{}), true, nil
	case "v2_clusters":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("cluster_name", TypeVarchar, 255),
			vcol("description", TypeVarchar, 255), vcol("options", TypeVarchar, 1024),
			vcol("attributes", TypeVarchar, 1024),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, clusterName, desc, "{}", attrs})
		}
		return makeRel(cols, rows), true, nil
	case "v2_clustersets":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("cluster_set_id", TypeVarchar, 36),
			vcol("cluster_set_name", TypeVarchar, 255), vcol("cluster_type", TypeVarchar, 32),
			vcol("options", TypeVarchar, 1024), vcol("attributes", TypeVarchar, 1024),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, clusterID, clusterName + "_cs", clusterType, "{}", attrs})
		}
		return makeRel(cols, rows), true, nil
	case "v2_replicasets":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("replicaset_id", TypeVarchar, 36),
			vcol("replicaset_name", TypeVarchar, 255), vcol("cluster_type", TypeVarchar, 32),
			vcol("topology_mode", TypeVarchar, 32), vcol("primary_member_id", TypeVarchar, 36),
			vcol("options", TypeVarchar, 1024), vcol("attributes", TypeVarchar, 1024),
		}
		var rows [][]any
		if ok {
			rows = append(rows, []any{clusterID, rsID, "default", clusterType, topology, primary, "{}", attrs})
		}
		return makeRel(cols, rows), true, nil
	case "v2_instances":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("replicaset_id", TypeVarchar, 36),
			vcol("instance_id", TypeVarchar, 36), vcol("mysql_server_uuid", TypeVarchar, 36),
			vcol("address", TypeVarchar, 255), vcol("mysql_version", TypeVarchar, 64),
			vcol("options", TypeVarchar, 1024), vcol("attributes", TypeVarchar, 1024),
		}
		var rows [][]any
		for _, inst := range instances {
			rows = append(rows, []any{inst.ClusterID, inst.ReplicaSet, inst.InstanceID, inst.UUID, inst.Address, inst.Version, "{}", attrs})
		}
		return makeRel(cols, rows), true, nil
	case "v2_router_instances":
		cols := []relColumn{
			vcol("cluster_id", TypeVarchar, 36), vcol("router_id", TypeVarchar, 36),
			vcol("address", TypeVarchar, 255), vcol("options", TypeVarchar, 1024),
		}
		return makeRel(cols, [][]any{}), true, nil
	}
	_ = strings.TrimSpace
	_ = fmt.Sprint
	return nil, false, nil
}
