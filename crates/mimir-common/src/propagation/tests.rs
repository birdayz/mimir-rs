#[cfg(test)]
#[allow(clippy::module_inception)]
mod tests {
    use crate::propagation::{
        Carrier, Context, ContextKey, Extractor, HttpHeaderCarrier, Injector, MapCarrier,
        MultiExtractor, MultiInjector, Result,
    };

    #[derive(Clone, Debug)]
    struct TestContextKey;

    fn test_key(key: &str) -> ContextKey<TestContextKey> {
        ContextKey::new(key)
    }

    struct TestExtractor {
        key: String,
        err: Option<String>,
    }

    impl Extractor for TestExtractor {
        fn extract_from_carrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context> {
            if let Some(err) = &self.err {
                return Err(err.clone().into());
            }
            Ok(ctx.with_value(test_key(&self.key), carrier.get(&self.key)))
        }
    }

    struct TestInjector {
        key: String,
        err: Option<String>,
    }

    impl Injector for TestInjector {
        fn inject_to_carrier(&self, ctx: &Context, carrier: &mut dyn Carrier) -> Result<()> {
            if let Some(err) = &self.err {
                return Err(err.clone().into());
            }
            let value = ctx
                .value::<TestContextKey, String>(&test_key(&self.key))
                .cloned()
                .unwrap_or_default();
            carrier.add(&self.key, &value);
            Ok(())
        }
    }

    fn test_carrier(c: &mut dyn Carrier) {
        c.set_all("Foo", vec!["bar".to_string()]);
        c.set_all(
            "Multi-Value",
            vec!["value-1".to_string(), "value-2".to_string()],
        );
        c.set_all("not-canonical", vec!["canonical-value".to_string()]);

        assert_eq!("bar", c.get("Foo"));
        assert_eq!(vec!["bar".to_string()], c.get_all("Foo"));
        assert_eq!("value-1", c.get("Multi-Value"));
        assert_eq!(
            vec!["value-1".to_string(), "value-2".to_string()],
            c.get_all("Multi-Value")
        );
        assert_eq!("canonical-value", c.get("Not-Canonical"));
        assert_eq!(
            vec!["canonical-value".to_string()],
            c.get_all("Not-Canonical")
        );
        assert_eq!("", c.get("not-set"));
        assert!(c.get_all("not-set").is_empty());

        // Check that using non-canonical names works too.
        assert_eq!("bar", c.get("fOO"));
        assert_eq!(vec!["bar".to_string()], c.get_all("fOO"));

        c.add("another", "value");
        assert_eq!(vec!["value".to_string()], c.get_all("Another"));
        c.add("Another", "other-value");
        assert_eq!(
            vec!["value".to_string(), "other-value".to_string()],
            c.get_all("Another")
        );
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestMultiExtractor_ExtractFromCarrier_HappyPath
    #[test]
    fn test_multi_extractor_extract_from_carrier_happy_path() {
        let mut c = MapCarrier::new();
        c.set_all("Key-1", vec!["value-1".to_string()]);
        c.set_all("Key-2", vec!["value-2".to_string(), "value-3".to_string()]);

        let extractor = MultiExtractor {
            extractors: vec![
                Box::new(TestExtractor {
                    key: "Key-1".to_string(),
                    err: None,
                }),
                Box::new(TestExtractor {
                    key: "Key-2".to_string(),
                    err: None,
                }),
            ],
        };

        let ctx = Context::background().with_value(test_key("Base-Key"), "base-value".to_string());
        let ctx = extractor.extract_from_carrier(&ctx, &c).unwrap();
        assert_eq!(
            Some(&"value-1".to_string()),
            ctx.value::<TestContextKey, String>(&test_key("Key-1"))
        );
        assert_eq!(
            Some(&"value-2".to_string()),
            ctx.value::<TestContextKey, String>(&test_key("Key-2"))
        );
        assert_eq!(
            Some(&"base-value".to_string()),
            ctx.value::<TestContextKey, String>(&test_key("Base-Key")),
            "should use provided context as parent context"
        );
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestMultiExtractor_ExtractFromCarrier_Error
    #[test]
    fn test_multi_extractor_extract_from_carrier_error() {
        let c = MapCarrier::new();
        let extractor = MultiExtractor {
            extractors: vec![Box::new(TestExtractor {
                key: String::new(),
                err: Some("something went wrong".to_string()),
            })],
        };

        let err = extractor
            .extract_from_carrier(&Context::background(), &c)
            .unwrap_err();
        assert_eq!("something went wrong", err.to_string());
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestMultiInjector_InjectToCarrier_HappyPath
    #[test]
    fn test_multi_injector_inject_to_carrier_happy_path() {
        let injector = MultiInjector {
            injectors: vec![
                Box::new(TestInjector {
                    key: "Key-1".to_string(),
                    err: None,
                }),
                Box::new(TestInjector {
                    key: "Key-2".to_string(),
                    err: None,
                }),
            ],
        };

        let mut c = MapCarrier::new();
        let ctx = Context::background()
            .with_value(test_key("Key-1"), "value-1".to_string())
            .with_value(test_key("Key-2"), "value-2".to_string());
        injector.inject_to_carrier(&ctx, &mut c).unwrap();

        assert_eq!("value-1", c.get("Key-1"));
        assert_eq!("value-2", c.get("Key-2"));
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestMultiInjector_InjectToCarrier_Error
    #[test]
    fn test_multi_injector_inject_to_carrier_error() {
        let injector = MultiInjector {
            injectors: vec![Box::new(TestInjector {
                key: String::new(),
                err: Some("something went wrong".to_string()),
            })],
        };

        let mut c = MapCarrier::new();
        let err = injector
            .inject_to_carrier(&Context::background(), &mut c)
            .unwrap_err();
        assert_eq!("something went wrong", err.to_string());
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestMapCarrier
    #[test]
    fn test_map_carrier() {
        test_carrier(&mut MapCarrier::new());
    }

    // Upstream: pkg/util/propagation/propagation_test.go::TestHttpHeaderCarrier
    #[test]
    fn test_http_header_carrier() {
        test_carrier(&mut HttpHeaderCarrier::default());
    }
}
