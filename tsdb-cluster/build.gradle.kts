plugins {
    id("tsdb.java-conventions")
    `java-library`
}

dependencies {
    api(project(":tsdb-core"))
    api(project(":tsdb-proto"))
    api(libs.jackson.databind)
    implementation(libs.jackson.dataformat.yaml)
    implementation(libs.grpc.netty.shaded)

    testImplementation(libs.grpc.inprocess)
}
