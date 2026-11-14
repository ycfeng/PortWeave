plugins {
    alias(libs.plugins.android.library)
}

tasks.register<org.gradle.api.tasks.testing.Test>("stcpStandbyInteropTest") {
    group = "verification"
    description = "Verifies on-demand STCP standby against the pinned official frp binaries."
    dependsOn(":frpc-stcp-visitor:frpcInteropTest", "compileDebugUnitTestKotlin", "processDebugUnitTestJavaRes")
    val unitTest = tasks.named<org.gradle.api.tasks.testing.Test>("testDebugUnitTest").get()
    testClassesDirs = unitTest.testClassesDirs
    classpath = unitTest.classpath
    filter { includeTestsMatching("*FrpcStandbyInteropTest") }
    useJUnit()
    testLogging.showStandardStreams = true
    val os = System.getProperty("os.name").lowercase().let {
        when { it.contains("mac") || it.contains("darwin") -> "darwin"; it.contains("win") -> "windows"; else -> "linux" }
    }
    val arch = if (System.getProperty("os.arch") in listOf("aarch64", "arm64")) "arm64" else "amd64"
    systemProperty("portweave.frp.bin", gradle.gradleUserHomeDir.resolve("caches/portweave/frp-interop/v0.69.1/bin-${os}_$arch").absolutePath)
}

android {
    namespace = "dev.portweave.tunnel.engine"
    compileSdk = 36
    defaultConfig { minSdk = 26 }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_21
        targetCompatibility = JavaVersion.VERSION_21
    }
}

kotlin { jvmToolchain(21) }

dependencies {
    api(project(":core"))
    api(project(":frpc-stcp-visitor"))
    implementation(libs.bcprov)
    implementation(libs.jsch)
    implementation(libs.kotlinx.coroutines.android)

    testImplementation(libs.junit)
    testImplementation(libs.bcpkix)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.sshd.common)
    testImplementation(libs.sshd.core)
}
