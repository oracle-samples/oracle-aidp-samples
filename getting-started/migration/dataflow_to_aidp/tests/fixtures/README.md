# Test a Data Flow packager archive

The default tests build their own small wheels and use the console-script RECORD captured from Oracle’s Data Flow dependency packager. The packager installed the sample module and recorded its generated command as `../../../bin/sample-command`. The test checks package ownership and the decision to reuse a matching wheel. [Captured RECORD](packager-console-record.csv) · [Synthetic wheel source](../wheel_fixture.py)

To run against the complete packager ZIP, start in the migration sample directory. Set `PLATFORM` and `PACKAGER` to the matching Linux platform and image listed in the Oracle guide. The following commands create the inputs, run the packager, and pass its original output to the test. [Official packager images and build instructions](https://docs.oracle.com/en-us/iaas/Content/data-flow/using/third-party-provide-archive.htm)

```bash
python tests/wheel_fixture.py work/console-packager
docker run --rm --platform "$PLATFORM" -v "$PWD/work/console-packager:/opt/dataflow" "$PACKAGER" -p 3.11
DF2AIDP_PACKAGER_ARCHIVE="$PWD/work/console-packager/archive.zip" python -m unittest discover -s tests -p test_plan.py
```

The integration test first plans the unmodified archive. It then adds the wheel from the same build directory to a temporary copy and plans again. The first plan requests a compatible wheel and the second selects it.

An additional packager run with NumPy 1.26.4 on Linux ARM64 produced the `f2py` console command and recompiled a bytecode file that the wheel already shipped. Pip recorded both its original digest and an unhashed cache row. The bytecode regression checks that the planner still requires the matching original wheel and verified Python source. [Planner tests](../test_plan.py)
