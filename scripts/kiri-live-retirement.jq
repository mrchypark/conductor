# Input: unfiltered namespace Deployment + PDB list. Never infer deletion
# from a missing label, a terminating object or deploymentCleaned alone.
def check($ok; $why): if $ok then . else error($why) end;
def one($why): check(length==1; $why) | .[0];
# Compare [seconds, nanoseconds] lexicographically, never epoch floats.
def utc:
    check(test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,9})?(Z|[+]00:00)\\z"); "invalid UTC timestamp")
    | sub("[+]00:00$";"Z") | .[:-1] | split(".")
    | (.[0]+"Z") as $iso
    | (try ($iso|fromdateiso8601) catch null) as $seconds
    | check($seconds!=null and ($seconds|todateiso8601)==$iso; "invalid UTC timestamp")
    | [$seconds, (((.[1] // "")+"000000000")[:9]|tonumber)];
def cluster($uid):
    [$clusters[0].items[] | select(.metadata.uid==$uid)]
    | one("missing or ambiguous RhizaCluster "+$uid)
    | check(.apiVersion=="rhiza.mrchypark.dev/v1alpha2" and .kind=="RhizaCluster" and
            .metadata.namespace==$ns and .metadata.deletionTimestamp==null; "invalid cluster "+$uid);
def owned($parent):
    .metadata.ownerReferences as $refs
    | ($refs|length)==1 and $refs[0].controller==true and
      $refs[0].apiVersion==$parent.apiVersion and $refs[0].kind==$parent.kind and
      $refs[0].name==$parent.metadata.name and $refs[0].uid==$parent.metadata.uid;
def identity:
    check(.metadata.namespace==$ns and .metadata.deletionTimestamp==null and
          (.metadata.uid|type=="string" and length>0); "missing UID or terminating "+.metadata.name)
    | .metadata | {name,uid};
def pair($cr; $name):
    . as $resources |
    {"rhiza.mrchypark.dev/cluster-uid":$cr.metadata.uid,"rhiza.mrchypark.dev/generation":"0"} as $labels
    | [.items[] | select(.kind=="Deployment" and .metadata.name==$name)]
    | one("expected Deployment "+$name)
    | check(.apiVersion=="apps/v1" and owned($cr) and .metadata.uid==$cr.status.applicationInit.plan.deploymentUID;
            "Deployment owner or assignment mismatch "+$name)
    | check($phase!="cleaned" or $cr.metadata.uid!=$target or (.spec.replicas==3 and .status.readyReplicas==3);
            "Green Deployment not ready")
    | . as $dep
    | [$resources.items[] | select(.kind=="PodDisruptionBudget" and .metadata.name==($name+"-pdb"))]
    | one("expected PDB "+$name)
    | check(.apiVersion=="policy/v1" and owned($dep) and .metadata.labels==$labels and .spec.selector=={matchLabels:$labels}
            and .spec.maxUnavailable==1 and .spec.minAvailable==null; "invalid managed PDB "+$name)
    | {cluster:$cr.metadata.uid,deployment:($dep|identity),pdb:identity};

cluster($source) as $blue
| check($blue.metadata.name=="conductor" and $blue.spec.provisionalRetentionSeconds==90;
        "unexpected Blue or missing live retention")
| if $phase=="before" then
    check($blue.status.retired==null; "Blue already retired")
    | {blue:pair($blue; $blueName)}
  else
    cluster($target) as $green
    | $blue.status.retired as $r
    | check($r.successorUID==$target and $green.status.retired==null; "invalid retirement successor")
    | pair($green; $greenName) as $active
    | if $phase=="retired" then
        check($r.deploymentCleaned==false and $r.cleanedAt==null; "Blue already cleaned")
        | pair($blue; $blueName) as $old
        | check($old==$prior[0].blue; "Blue identities changed")
        | {blue:$old,green:$active,retiredAt:$r.retiredAt}
      elif $phase=="cleaned" then
        $prior[0] as $saved
        | check($active==$saved.green and $r.retiredAt==$saved.retiredAt; "Green or retirement changed")
        | check($saved.blueAbsent!=true or $r.cleanedAt==$saved.cleanedAt; "Blue cleanedAt changed")
        | [.items[] | select(.metadata.name==$blueName or .metadata.name==($blueName+"-pdb") or
              .metadata.uid==$saved.blue.deployment.uid or .metadata.uid==$saved.blue.pdb.uid or
              .metadata.labels["rhiza.mrchypark.dev/cluster-uid"]==$source or
              any(.metadata.ownerReferences[]?; .uid==$source or .uid==$saved.blue.deployment.uid))
           | check((.metadata.name==$blueName and .metadata.uid==$saved.blue.deployment.uid) or
                   (.metadata.name==($blueName+"-pdb") and .metadata.uid==$saved.blue.pdb.uid);
                   "unexpected replacement Blue resource")
           | .metadata] as $remaining
        | ($r.retiredAt|utc) as $start
        | ($start | .[0]+=85) as $lower
        | ($start | .[0]+=90) as $deadline
        | check($crRead <= $began and $began <= $ended; "clock moved backwards")
        | check($ended >= $deadline or ($r.deploymentCleaned==false and $r.cleanedAt==null);
                "invalid Blue cleanup status before retention deadline")
        | if $r.cleanedAt!=null then
            ($r.cleanedAt|utc) as $cleaned
            | check($cleaned >= $deadline; "early Blue cleanedAt")
            | check($cleaned < ($crRead | .[0]+=2); "future Blue cleanedAt")
          else . end
        # Only a read completed before the deadline proves premature loss.
        | if $ended < $deadline then
            check(($remaining|length)==2 and all($remaining[]; .deletionTimestamp==null);
                  "Blue missing or terminating before retention deadline")
            | check(pair($blue; $blueName)==$saved.blue; "Blue identities changed")
          else . end
        | if $began >= $lower and $ended < $deadline and $saved.retained==null then
            $saved + {retained: {began:$began, ended:$ended}}
          elif $ended >= $deadline and ($saved.retained |
              (.began >= $lower and .began <= .ended and .ended < $deadline) | not) then
            error("missing Blue retention observation at 85-90s")
          elif ($remaining|length)>0 or $r.deploymentCleaned==false then
            ("waiting for Blue cleanup: "+($remaining|map(.name)|join(","))+"\n") | halt_error(10)
          else
            check($r.deploymentCleaned==true and $r.cleanedAt!=null;
                  "Blue cleanup not confirmed after retention")
            | $saved + {blueAbsent:true,cleanedAt:$r.cleanedAt}
          end
      else error("unknown retirement phase") end
  end
