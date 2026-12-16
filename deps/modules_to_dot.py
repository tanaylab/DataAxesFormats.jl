"""
Prints the graph of the modules of the package, in graphviz's dot language. There is an edge from a module to each
module which uses it, unless the use goes through another module.
"""

from glob import glob


def _read_modules() -> tuple[dict[str, set[str]], dict[str, str]]:
    # The modules which each module of `src` uses, and the name of the file which holds each module.
    dependencies_of: dict[str, set[str]] = {}
    file_name_of: dict[str, str] = {}
    module_name = ""
    for module_path in sorted(glob("src/*.jl")):
        with open(module_path, "r", encoding="utf-8") as module_file:
            for line in module_file.readlines():
                line = line[:-1]

                if "..." in line:
                    continue

                if line.startswith("module "):
                    module_name = line[7:]
                    if " " not in module_name:
                        dependencies_of[module_name] = set()
                        file_name_of[module_name] = module_path.split("/")[1][:-3]
                    continue

                parts = line.split(" ..")
                if len(parts) == 2:
                    dependency_name = parts[1].split(".")[0]
                    if " " not in dependency_name:
                        dependencies_of[module_name].add(dependency_name)

    # A module from elsewhere, such as one in `vendored`, is not shown.
    for dependency_names in dependencies_of.values():
        dependency_names.intersection_update(dependencies_of.keys())
    return dependencies_of, file_name_of


def _is_reachable(
    dependencies_of: dict[str, set[str]], dependency_name: str, module_name: str, path: list[str]
) -> bool:
    # Whether the module uses the dependency through another module. The path holds the modules visited on the way.
    if module_name in path:
        return False

    for other_dependency_name in dependencies_of[module_name]:
        if other_dependency_name == dependency_name:
            if len(path) == 0:
                continue
            return True
        path.append(module_name)
        if _is_reachable(dependencies_of, dependency_name, other_dependency_name, path):
            return True
        path.pop()
    return False


def _main() -> None:
    dependencies_of, file_name_of = _read_modules()
    for module_name, dependency_names in dependencies_of.items():
        dependencies_of[module_name] = {
            dependency_name
            for dependency_name in dependency_names
            if not _is_reachable(dependencies_of, dependency_name, module_name, [])
        }

    print("digraph {")
    print('node [ fontname = "Sans-Serif" ];')

    # Sorted, since the order of a set differs between runs. Graphviz lays out the nodes in the order they are given.
    for module_name, dependency_names in sorted(dependencies_of.items()):
        # The package's own module is in the file named after it, and is not one of the modules shown.
        if file_name_of[module_name] != module_name:
            # The link is relative to the HTML page, since `document.py` inlines the SVG into it.
            print(
                f"{module_name} [ shape = box, color = white, margin = 0.03, width = 0, height = 0, "
                f'URL = "{file_name_of[module_name]}.html" target = _top ];'
            )
        for dependency_name in sorted(dependency_names):
            print(f"{dependency_name} -> {module_name};")

    print("}")


_main()
