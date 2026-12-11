#if canImport(Testing)
import Testing
import H2

@Suite("H2 Swift Export Tests")
struct H2ExportTests {
    @Test("H2 swift module imported cleanly")
    func testSwiftModuleLoads() throws {
        #expect(Bool(true), "H2 swift module imported cleanly")
    }
}
#elseif canImport(XCTest)
import XCTest
import H2

final class H2ExportTests: XCTestCase {
    func testSwiftModuleLoads() throws {
        XCTAssertTrue(true, "H2 swift module imported cleanly")
    }
}
#endif
