#!/bin/ksh
mBaseDir="/sas/config/Lev1/SASApp"
basefile=$(basename "$1" .sas)
mLogDir="/sas/ci360direct/stplogs/${basefile}"
mCodeDir="/sas/context/programs/ci360-new-identities-uploader"
cd ${mCodeDir}

if [[ -n $1 ]];then
  echo "Running [$1]"
else
  echo "Usage: $0 sas-program.sas"
  exit 1
fi

echo Start `date`
cmd="$mBaseDir/sas.sh -sysin $mCodeDir/$1 -log $mLogDir/${basefile}_$(date +"%Y%m%d%H%M%S").log -print $mLogDir/${basefile}_$(date +"%Y%m%d%H%M%S").lst"
echo $cmd
$cmd
rc=$?
echo End with rc=$rc at `date`
exit $rc
