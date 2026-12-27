# Load the package with every direct dependency of the active tool environment, as the stage which runs there may load
# them together. An extension whose triggers come from both (e.g. PlotlyDocumenter's PlotlyBaseExt, which the package's
# PlotlyBase triggers) then compiles here, since `Pkg.precompile` of each project alone compiles none of them. The
# stage itself runs with `--compiled-modules=strict`, which would load the package without such an extension. The
# package is loaded first, as the tests load it, so in the tests' environment each image of a dependency which
# doesn't match the package's own images is compiled again here (see `deps/precompile.sh`).

using TOML

# A tool environment doesn't depend on the package. The package's own project comes first, as in `jet.jl` and
# `document.jl`, so the package is found in the current directory.
pushfirst!(LOAD_PATH, ".")

package_name = TOML.parsefile("Project.toml")["name"]
Base.require(Main, Symbol(package_name))
for name in sort!(collect(keys(TOML.parsefile(Base.active_project())["deps"])))
    Base.require(Main, Symbol(name))
end
