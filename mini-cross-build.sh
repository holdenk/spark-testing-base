#!/bin/bash
# Build, sign and release spark-testing-base for every supported Spark version.
# To (re)release only some Spark versions pass them, e.g. after a partial
# failure: ./mini-cross-build.sh 4.1.0 4.1.1
set -ex
spark_versions=(
  3.5.0 3.5.1 3.5.2 3.5.3 3.5.4 3.5.5 3.5.6 3.5.7 3.5.8 3.5.9 3.5.10
  4.0.0 4.0.1 4.0.2 4.0.3 4.0.4 4.0.5
  4.1.0 4.1.1 4.1.2 4.1.3 4.1.4
  4.2.0 4.2.1
  4.3.0
)
if [ $# -gt 0 ]; then
  spark_versions=("$@")
fi
# sbt doesn't read the JAVA_HOME env variable.
SBT_EXTRA=""
if [ -n "$JAVA_HOME" ]; then
  SBT_EXTRA="-java-home $JAVA_HOME"
fi
# Avoid m2 race conditions which "shouldn't" happen but do by running update in serial.
for spark_version in "${spark_versions[@]}"
do
  echo "Updating $spark_version"
  sbt $SBT_EXTRA -DsparkVersion=$spark_version +update
done
pids=()
for spark_version in "${spark_versions[@]}"
do
  echo "Building $spark_version"
  build_dir="/tmp/spark-testing-base-$spark_version-magic"
  rm -rf "${build_dir}"
  mkdir -p "${build_dir}"
  cp -af ./ "${build_dir}"
  cd "${build_dir}"
  sleep 2
  # sonaRelease uploads the bundle and releases it, sonaUpload would upload it a second time.
  nice -n 10 sbt $SBT_EXTRA -DsparkVersion=$spark_version version clean +publishSigned sonaRelease &
  pids+=($!)
  cd -
done
# A plain wait always succeeds, so check each build to not miss a version which failed to release.
set +x
failed=()
for i in "${!pids[@]}"
do
  wait "${pids[$i]}" || failed+=("${spark_versions[$i]}")
done
if [ ${#failed[@]} -gt 0 ]; then
  echo "FAILED to release for Spark: ${failed[*]}"
  echo "To retry only those: $0 ${failed[*]}"
  exit 1
fi
echo "Released for Spark: ${spark_versions[*]}"
