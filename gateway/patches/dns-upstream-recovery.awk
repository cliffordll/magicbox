# Backport apache/apisix#13137 until the APISIX base image includes the fix.
# Leave the existing caller responsible for updating nodes and its cache version.
/^local function compare_upstream_node\(/ { compare = 1 }
/^end$/ { compare = 0 }
compare && $0 == "        old_t = up_conf.original_nodes" {
    print "        if #up_conf.nodes > 0 then"
    print "    " $0
    print "        end"
    patched++
    next
}
{ print }
END {
    if (patched != 1) {
        print "APISIX DNS recovery backport did not match exactly once; check the base image" > "/dev/stderr"
        exit 1
    }
}
